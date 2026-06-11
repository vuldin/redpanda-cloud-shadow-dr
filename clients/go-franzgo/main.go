// Cross-region shadow-DR failover test client (franz-go).
//
// Implements the shared client contract (docs/client-contract.md). franz-go is
// the engine behind Redpanda Connect, so this isolates franz-go's behavior:
//   - producer fails over natively (franz-go mixes seed brokers in; no KIP cfg)
//   - a long-lived consumer riding through a promote is expected to STALL on
//     UNKNOWN_TOPIC_ID (the shadow assigns a new topic id). Set
//     PURGE_ON_UNKNOWN_TOPIC_ID=true to test the prescribed workaround
//     (PurgeTopicsFromClient + re-add), the "rpzk" trick.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

var (
	clientName = env("CLIENT_NAME", "go-franzgo")
	role       = env("ROLE", "producer")
	topic      = env("TOPIC", "dr-test")
	partition  = int32(envInt("PARTITION", 0))
	rate       = envInt("RATE_PER_SEC", 50)
)

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func envInt(k string, d int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return d
}
func nowNs() int64 { return time.Now().UnixNano() }

func emit(row map[string]any) {
	b, _ := json.Marshal(row)
	fmt.Println(string(b))
}

func commonOpts() []kgo.Opt { return commonOptsFor(os.Getenv("BOOTSTRAP_SERVERS")) }

func commonOptsFor(seedCSV string) []kgo.Opt {
	seeds := strings.Split(seedCSV, ",")
	opts := []kgo.Opt{kgo.SeedBrokers(seeds...)}
	proto := env("SECURITY_PROTOCOL", "SASL_SSL")
	if strings.Contains(proto, "SASL") {
		m := scram.Auth{User: os.Getenv("SASL_USERNAME"), Pass: os.Getenv("SASL_PASSWORD")}.AsSha256Mechanism()
		opts = append(opts, kgo.SASL(m))
	}
	if strings.Contains(proto, "SSL") {
		opts = append(opts, kgo.DialTLSConfig(tlsConfig()))
	}
	return opts
}

func tlsConfig() *tls.Config {
	ca := env("TLS_CA_LOCATION", "/etc/tls/ca-bundle.pem")
	cfg := &tls.Config{}
	if pem, err := os.ReadFile(ca); err == nil {
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(pem)
		cfg.RootCAs = pool
	}
	if cert, key := os.Getenv("TLS_CERT_LOCATION"), os.Getenv("TLS_KEY_LOCATION"); cert != "" && key != "" {
		if c, err := tls.LoadX509KeyPair(cert, key); err == nil {
			cfg.Certificates = []tls.Certificate{c}
		}
	}
	return cfg
}

func runProducer() {
	opts := append(commonOpts(),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
	defer cl.Close()
	ctx := context.Background()
	var seq int64
	var interval time.Duration
	if rate > 0 {
		interval = time.Second / time.Duration(rate)
	}
	for {
		ts := nowNs()
		val, _ := json.Marshal(map[string]any{"client": clientName, "partition": partition, "seq": seq, "produce_ts_ns": ts})
		rec := &kgo.Record{
			Topic:     topic,
			Partition: partition,
			Key:       []byte(clientName),
			Value:     val,
			Headers:   []kgo.RecordHeader{{Key: "produce_ts_ns", Value: []byte(strconv.FormatInt(ts, 10))}},
		}
		sentSeq := seq
		cl.Produce(ctx, rec, func(r *kgo.Record, err error) {
			if err != nil {
				emit(map[string]any{"kind": "produce", "client": clientName, "role": "producer",
					"partition": partition, "seq": sentSeq, "status": "error", "offset": nil,
					"ts_ns": nowNs(), "err": err.Error()})
				return
			}
			emit(map[string]any{"kind": "produce", "client": clientName, "role": "producer",
				"partition": r.Partition, "seq": sentSeq, "status": "acked", "offset": r.Offset,
				"ts_ns": nowNs()})
		})
		seq++
		if interval > 0 {
			time.Sleep(interval)
		}
	}
}

func runConsumer(role string) {
	group := os.Getenv("GROUP")
	opts := append(commonOpts(), kgo.ConsumeTopics(topic))
	if role == "fresh" {
		if group == "" {
			group = fmt.Sprintf("%s-fresh-%s", clientName, env("RUN_ID", strconv.FormatInt(nowNs(), 10)))
		}
		opts = append(opts, kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	} else if group == "" {
		group = clientName + "-longlived"
	}
	opts = append(opts, kgo.ConsumerGroup(group))
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
	defer cl.Close()
	fmt.Fprintf(os.Stderr, "[%s/%s] consuming %s group=%s\n", clientName, role, topic, group)
	purge := env("PURGE_ON_UNKNOWN_TOPIC_ID", "false") == "true"
	ctx := context.Background()
	for {
		fs := cl.PollFetches(ctx)
		fs.EachError(func(t string, p int32, err error) {
			fmt.Fprintf(os.Stderr, "[%s/%s] fetch err t=%s p=%d: %v\n", clientName, role, t, p, err)
			if errors.Is(err, kerr.UnknownTopicID) && purge {
				// rpzk workaround: drop the stale topic-id->name mapping and re-add.
				fmt.Fprintf(os.Stderr, "[%s/%s] UNKNOWN_TOPIC_ID -> PurgeTopicsFromClient + re-add\n", clientName, role)
				cl.PurgeTopicsFromClient(topic)
				cl.AddConsumeTopics(topic)
			}
		})
		fs.EachRecord(func(r *kgo.Record) {
			var seq any
			var pts int64
			var payload map[string]any
			if json.Unmarshal(r.Value, &payload) == nil {
				seq = payload["seq"]
				if f, ok := payload["produce_ts_ns"].(float64); ok {
					pts = int64(f)
				}
			}
			var e2e any
			if pts > 0 {
				e2e = float64(nowNs()-pts) / 1e6
			}
			emit(map[string]any{"kind": "consume", "client": clientName, "role": role,
				"partition": r.Partition, "seq": seq, "offset": r.Offset, "ts_ns": nowNs(),
				"committed": r.Offset + 1, "e2e_ms": e2e})
		})
	}
}

// runProducerSwitch is the producer: explicit cluster switch + rewind.
// Produce to the primary; after SWITCH_AFTER_FAILURES consecutive delivery
// failures, switch to the other cluster and rewind seq to last_acked+1 so every
// un-acked record is re-produced (no producer-side loss). STICKY=true switches
// once and stays; STICKY=false alternates (follow whichever cluster is reachable).
// The PRIMARY uses a SHORT delivery timeout (fail fast -> trigger switch); the
// SECONDARY a LONG one (ride the promote instead of timing out + dropping).
func runProducerSwitch() {
	boots := map[string]string{"primary": os.Getenv("PRIMARY_SEED"), "secondary": os.Getenv("SHADOW_SEED")}
	switchAfter := int64(envInt("SWITCH_AFTER_FAILURES", 3))
	sticky := env("STICKY", "true") == "true"
	fastT := time.Duration(envInt("MESSAGE_TIMEOUT_MS", 4000)) * time.Millisecond
	slowT := time.Duration(envInt("SECONDARY_MESSAGE_TIMEOUT_MS", 120000)) * time.Millisecond
	altT := time.Duration(envInt("ALT_MESSAGE_TIMEOUT_MS", 15000)) * time.Millisecond
	var interval time.Duration
	if rate > 0 {
		interval = time.Second / time.Duration(rate)
	}
	var consecFail int64
	var lastAcked int64 = -1
	mk := func(seed string, timeout time.Duration) *kgo.Client {
		opts := append(commonOptsFor(seed),
			kgo.RecordPartitioner(kgo.ManualPartitioner()),
			kgo.RequiredAcks(kgo.AllISRAcks()),
			kgo.RecordDeliveryTimeout(timeout),
		)
		cl, err := kgo.NewClient(opts...)
		if err != nil {
			fmt.Fprintln(os.Stderr, "client:", err)
			os.Exit(1)
		}
		return cl
	}
	initTimeout := altT
	if sticky {
		initTimeout = fastT
	}
	cluster := "primary"
	switched := false
	cl := mk(boots["primary"], initTimeout)
	fmt.Fprintf(os.Stderr, "[%s/producer] start cluster=primary sticky=%v switch_after=%d\n", clientName, sticky, switchAfter)
	ctx := context.Background()
	var seq int64
	for {
		if atomic.LoadInt64(&consecFail) >= switchAfter && (!sticky || !switched) {
			target := "secondary"
			if cluster == "secondary" {
				target = "primary"
			}
			emit(map[string]any{"kind": "switch", "client": clientName, "from": cluster, "to": target,
				"at_seq": seq, "last_acked": atomic.LoadInt64(&lastAcked), "ts_ns": nowNs()})
			cl.Close()
			cluster = target
			atomic.StoreInt64(&consecFail, 0)
			to := altT
			if sticky {
				switched = true
				to = slowT
			}
			cl = mk(boots[target], to)
			seq = atomic.LoadInt64(&lastAcked) + 1 // rewind: re-produce since last ack -> no loss
		}
		ts := nowNs()
		val, _ := json.Marshal(map[string]any{"client": clientName, "partition": partition, "seq": seq, "produce_ts_ns": ts})
		rec := &kgo.Record{Topic: topic, Partition: partition, Key: []byte(clientName), Value: val,
			Headers: []kgo.RecordHeader{{Key: "produce_ts_ns", Value: []byte(strconv.FormatInt(ts, 10))}}}
		sentSeq := seq
		curCluster := cluster
		cl.Produce(ctx, rec, func(r *kgo.Record, err error) {
			if err != nil {
				atomic.AddInt64(&consecFail, 1)
				emit(map[string]any{"kind": "produce", "client": clientName, "role": "producer", "cluster": curCluster,
					"partition": partition, "seq": sentSeq, "status": "error", "offset": nil, "ts_ns": nowNs(), "err": err.Error()})
				return
			}
			atomic.StoreInt64(&consecFail, 0)
			for {
				old := atomic.LoadInt64(&lastAcked)
				if sentSeq <= old || atomic.CompareAndSwapInt64(&lastAcked, old, sentSeq) {
					break
				}
			}
			emit(map[string]any{"kind": "produce", "client": clientName, "role": "producer", "cluster": curCluster,
				"partition": r.Partition, "seq": sentSeq, "status": "acked", "offset": r.Offset, "ts_ns": nowNs()})
		})
		seq++
		if interval > 0 {
			time.Sleep(interval)
		}
	}
}

// runDualread is the consumer: read the SAME topic from BOTH clusters
// concurrently and dedup by (partition, seq). Shadowing is offset-preserving, so
// each cluster is a normal single-cluster consumer that never rides a promote ->
// no UNKNOWN_TOPIC_ID stall. On failover the dead cluster's reader goes quiet and
// the live one keeps delivering. No restart.
func runDualread() {
	baseGroup := env("GROUP", clientName+"-dualread")
	// DISTINCT group per cluster is REQUIRED (default): the shadow link syncs all
	// consumer-group offsets, so a SHARED group lets the primary's committed offset
	// clobber the secondary reader -> skip-after-promote silent loss. GROUP_MODE=shared
	// reproduces that for the consumer-group test scenario.
	groupMode := strings.ToLower(env("GROUP_MODE", "distinct"))
	groupFor := func(cluster string) string {
		if groupMode == "shared" {
			return baseGroup
		}
		return baseGroup + "-" + cluster
	}
	var mu sync.Mutex
	seen := map[string]bool{}
	reader := func(seed, clusterName string) {
		group := groupFor(clusterName)
		opts := append(commonOptsFor(seed), kgo.ConsumeTopics(topic), kgo.ConsumerGroup(group),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
		cl, err := kgo.NewClient(opts...)
		if err != nil {
			fmt.Fprintln(os.Stderr, "client:", err)
			return
		}
		defer cl.Close()
		fmt.Fprintf(os.Stderr, "[%s/dualread] reader cluster=%s group=%s\n", clientName, clusterName, group)
		ctx := context.Background()
		for {
			fs := cl.PollFetches(ctx)
			fs.EachError(func(t string, p int32, err error) {
				fmt.Fprintf(os.Stderr, "[%s/dualread/%s] err: %v\n", clientName, clusterName, err)
			})
			fs.EachRecord(func(r *kgo.Record) {
				var payload map[string]any
				var seqVal any
				var pts int64
				if json.Unmarshal(r.Value, &payload) == nil {
					seqVal = payload["seq"]
					if f, ok := payload["produce_ts_ns"].(float64); ok {
						pts = int64(f)
					}
				}
				key := fmt.Sprintf("%d-%v", r.Partition, seqVal)
				mu.Lock()
				if seen[key] {
					mu.Unlock()
					return
				}
				seen[key] = true
				mu.Unlock()
				var e2e any
				if pts > 0 {
					e2e = float64(nowNs()-pts) / 1e6
				}
				emit(map[string]any{"kind": "consume", "client": clientName, "role": "dualread",
					"served_by": clusterName, "partition": r.Partition, "seq": seqVal, "offset": r.Offset,
					"ts_ns": nowNs(), "committed": r.Offset + 1, "e2e_ms": e2e})
			})
		}
	}
	go reader(os.Getenv("PRIMARY_SEED"), "primary")
	go reader(os.Getenv("SHADOW_SEED"), "secondary")
	select {}
}

func main() {
	switch role {
	case "producer":
		runProducer()
	case "producer_switch":
		runProducerSwitch()
	case "longlived", "fresh":
		runConsumer(role)
	case "dualread":
		runDualread()
	default:
		fmt.Fprintln(os.Stderr, "unknown ROLE="+role)
		os.Exit(2)
	}
}
