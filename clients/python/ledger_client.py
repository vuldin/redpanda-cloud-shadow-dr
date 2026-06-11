#!/usr/bin/env python3
"""Cross-region shadow-DR failover test client (confluent-kafka / librdkafka).

Implements the shared client contract (see docs/client-contract.md). One process
per ROLE: producer | longlived | fresh. Emits a JSON-Lines ledger to stdout that
scripts/topic-truth.sh + score-failover.sh join the ledger against cluster truth
to compute RPO / RTO / silent loss across a failover.
"""
import json
import os
import sys
import threading
import time
import uuid

from confluent_kafka import Producer, Consumer, KafkaError, TopicPartition

C = os.environ.get("CLIENT_NAME", "python")
ROLE = os.environ.get("ROLE", "producer")
TOPIC = os.environ.get("TOPIC", "dr-test")
PARTITION = int(os.environ.get("PARTITION", "0"))
RATE = float(os.environ.get("RATE_PER_SEC", "50"))


def now_ns():
    return time.time_ns()


def emit(row):
    """Write one ledger line and flush (so kubectl logs streams it)."""
    sys.stdout.write(json.dumps(row, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def base_conf(bootstrap=None):
    conf = {"bootstrap.servers": bootstrap or os.environ["BOOTSTRAP_SERVERS"]}
    proto = os.environ.get("SECURITY_PROTOCOL", "SASL_SSL")
    conf["security.protocol"] = proto
    if "SASL" in proto:
        conf["sasl.mechanism"] = os.environ.get("SASL_MECHANISM", "SCRAM-SHA-256")
        conf["sasl.username"] = os.environ.get("SASL_USERNAME", "")
        conf["sasl.password"] = os.environ.get("SASL_PASSWORD", "")
    if "SSL" in proto:
        conf["ssl.ca.location"] = os.environ.get("TLS_CA_LOCATION", "/etc/tls/ca-bundle.pem")
        cert = os.environ.get("TLS_CERT_LOCATION")
        key = os.environ.get("TLS_KEY_LOCATION")
        if cert and key:
            conf["ssl.certificate.location"] = cert
            conf["ssl.key.location"] = key
        conf["ssl.endpoint.identification.algorithm"] = "https"
    # KIP-899 / KIP-1102 rebootstrap (lets librdkafka re-resolve seed brokers).
    if os.environ.get("REBOOTSTRAP_ENABLED", "true").lower() == "true":
        conf["metadata.recovery.strategy"] = "rebootstrap"
        conf["metadata.recovery.rebootstrap.trigger.ms"] = int(
            os.environ.get("REBOOTSTRAP_TRIGGER_MS", "10000"))
    # Detect the dead cluster fast.
    conf["socket.connection.setup.timeout.ms"] = int(
        os.environ.get("CONNECT_TIMEOUT_MS", "3000"))
    conf["reconnect.backoff.ms"] = 100
    conf["reconnect.backoff.max.ms"] = 1000
    conf["topic.metadata.refresh.interval.ms"] = int(
        os.environ.get("METADATA_REFRESH_MS", "5000"))
    return conf


def run_producer():
    conf = base_conf()
    conf.update({"acks": "all", "enable.idempotence": True})
    p = Producer(conf)
    seq = 0
    interval = 1.0 / RATE if RATE > 0 else 0

    def on_delivery(err, msg, sent_seq):
        if err is not None:
            emit({"kind": "produce", "client": C, "role": "producer",
                  "partition": PARTITION, "seq": sent_seq, "status": "error",
                  "offset": None, "ts_ns": now_ns(), "err": str(err)})
        else:
            emit({"kind": "produce", "client": C, "role": "producer",
                  "partition": msg.partition(), "seq": sent_seq, "status": "acked",
                  "offset": msg.offset(), "ts_ns": now_ns()})

    while True:
        ts = now_ns()
        val = json.dumps({"client": C, "partition": PARTITION, "seq": seq,
                          "produce_ts_ns": ts}, separators=(",", ":"))
        try:
            p.produce(TOPIC, value=val.encode(), key=C.encode(), partition=PARTITION,
                      headers=[("produce_ts_ns", str(ts))],
                      on_delivery=lambda e, m, s=seq: on_delivery(e, m, s))
        except BufferError:
            p.poll(0.5)
            continue
        seq += 1
        p.poll(0)
        if interval:
            time.sleep(interval)


def run_producer_switch():
    """PRODUCER: explicit, STICKY cluster switch (the sticky-switch pattern).

    Produce to the PRIMARY. After SWITCH_AFTER_FAILURES consecutive delivery
    failures (primary unreachable), close it and create a NEW producer pinned to
    the SECONDARY (sticky - never goes back), and rewind seq to last_acked+1 so
    every record since the last ack is re-produced to the secondary => NO LOSS.
    Records re-produced that also survived on the primary + got drained appear as
    at-least-once boundary duplicates (same seq, new offset); the dual-read
    consumer dedups them by seq.

    Why not rely on the client's multi-bootstrap auto-failover: measured ~60s for
    franz-go (loops on the dead primary leader). This explicit switch bounds the
    producer RTO to ~message.timeout + (time until the secondary is promoted).
    """
    primary = os.environ["PRIMARY_SEED"]
    secondary = os.environ["SHADOW_SEED"]
    switch_after = int(os.environ.get("SWITCH_AFTER_FAILURES", "3"))
    # STICKY (default, the sticky-switch pattern): switch primary->secondary ONCE and stay.
    # ALTERNATING (STICKY=false): keep following whichever cluster is reachable -
    # on N consecutive failures flip to the OTHER cluster, repeat. This gives
    # producers automatic failBACK too (consumers already get it from dual-read),
    # at the cost of re-introducing dual-write risk UNLESS a fence keeps only one
    # cluster reachable at a time (the same caveat as limitation 7.2). The
    # operator chooses which mode to run.
    sticky = os.environ.get("STICKY", "true").lower() == "true"
    fast_t = int(os.environ.get("MESSAGE_TIMEOUT_MS", "4000"))
    slow_t = int(os.environ.get("SECONDARY_MESSAGE_TIMEOUT_MS", "120000"))
    # alternating: a moderate timeout on EVERY cluster - long enough to ride a
    # promote, short enough to flip off a still-dead cluster.
    alt_t = int(os.environ.get("ALT_MESSAGE_TIMEOUT_MS", "15000"))
    interval = 1.0 / RATE if RATE > 0 else 0
    boots = {"primary": primary, "secondary": secondary}
    st = {"cluster": "primary", "consec_fail": 0, "last_acked": -1, "switched": False}

    def make_producer(bootstrap, timeout):
        # Short timeout -> failed records error fast -> consec_fail rises -> switch.
        # Long timeout -> records rewound into a still-read-only (promoting) cluster
        # RETRY through the promote instead of timing out and being DROPPED (that
        # loss is what cost java 36 records when both used the 4s timeout).
        conf = base_conf(bootstrap)
        conf.update({"acks": "all", "enable.idempotence": True, "message.timeout.ms": timeout})
        return Producer(conf)

    def on_delivery(err, msg, s):
        if err is not None:
            st["consec_fail"] += 1
            emit({"kind": "produce", "client": C, "role": "producer", "cluster": st["cluster"],
                  "partition": PARTITION, "seq": s, "status": "error", "offset": None,
                  "ts_ns": now_ns(), "err": str(err)})
        else:
            st["consec_fail"] = 0
            if s > st["last_acked"]:
                st["last_acked"] = s
            emit({"kind": "produce", "client": C, "role": "producer", "cluster": st["cluster"],
                  "partition": msg.partition(), "seq": s, "status": "acked",
                  "offset": msg.offset(), "ts_ns": now_ns()})

    p = make_producer(primary, fast_t if sticky else alt_t)
    mode = "sticky" if sticky else "alternating"
    sys.stderr.write(f"[{C}/producer] start cluster=primary mode={mode} switch_after={switch_after}\n"); sys.stderr.flush()
    seq = 0
    while True:
        if st["consec_fail"] >= switch_after and (not sticky or not st["switched"]):
            target = "secondary" if st["cluster"] == "primary" else "primary"
            emit({"kind": "switch", "client": C, "from": st["cluster"], "to": target,
                  "at_seq": seq, "last_acked": st["last_acked"], "ts_ns": now_ns()})
            try: p.flush(2)
            except Exception: pass
            st.update(cluster=target, consec_fail=0)
            if sticky:
                st["switched"] = True
                p = make_producer(boots[target], slow_t)  # secondary: long timeout, ride the promote
            else:
                p = make_producer(boots[target], alt_t)   # alternating: moderate timeout both ways
            seq = st["last_acked"] + 1  # rewind: re-produce since last ack -> no loss
        ts = now_ns()
        val = json.dumps({"client": C, "partition": PARTITION, "seq": seq,
                          "produce_ts_ns": ts}, separators=(",", ":"))
        try:
            p.produce(TOPIC, value=val.encode(), key=C.encode(), partition=PARTITION,
                      headers=[("produce_ts_ns", str(ts))],
                      on_delivery=lambda e, m, s=seq: on_delivery(e, m, s))
        except BufferError:
            p.poll(0.2)
            continue
        seq += 1
        p.poll(0)
        if interval:
            time.sleep(interval)


def run_consumer(role):
    if role == "fresh":
        group = os.environ.get("GROUP", f"{C}-fresh-{os.environ.get('RUN_ID', uuid.uuid4().hex[:8])}")
    else:
        group = os.environ.get("GROUP", f"{C}-longlived")
    conf = base_conf()
    conf.update({"group.id": group, "enable.auto.commit": True,
                 "auto.commit.interval.ms": 1000, "auto.offset.reset": "earliest"})
    c = Consumer(conf)
    c.subscribe([TOPIC])
    sys.stderr.write(f"[{C}/{role}] consuming {TOPIC} group={group}\n")
    sys.stderr.flush()
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                sys.stderr.write(f"[{C}/{role}] consume err: {msg.error()}\n")
                sys.stderr.flush()
            continue
        try:
            payload = json.loads(msg.value())
            seq = payload.get("seq")
            pts = payload.get("produce_ts_ns")
        except Exception:
            seq, pts = None, None
        e2e = (now_ns() - pts) / 1e6 if pts else None
        emit({"kind": "consume", "client": C, "role": role,
              "partition": msg.partition(), "seq": seq, "offset": msg.offset(),
              "ts_ns": now_ns(), "committed": msg.offset() + 1, "e2e_ms": e2e})


def run_dualread():
    """CONSUMER: read the SAME topic from BOTH clusters concurrently and dedup
    by the app key (seq), NOT (partition, offset). Shadowing preserves offsets,
    so a record COPIED by the shadow link keeps its (partition, offset) on both
    clusters -- but the switch producer rewinds and re-produces boundary records,
    which land at NEW offsets, so offset-based dedup would deliver duplicates.
    seq is stable across the rewind, so it is the correct dedup key (see the
    dedup note below). There is no single consumer riding through a promote ->
    no topic-ID stall and no librdkafka KIP-320 silent-skip exposure. On failover
    the dead cluster's reader just goes quiet; the live one keeps delivering. No
    restart.
    """
    primary = os.environ["PRIMARY_SEED"]
    secondary = os.environ["SHADOW_SEED"]
    base_group = os.environ.get("GROUP", f"{C}-dualread")
    # DISTINCT group per cluster is REQUIRED (default). The shadow link syncs ALL
    # consumer-group offsets (group_filters "*"), so a SHARED group lets the
    # primary reader's committed offset be replicated onto the secondary and
    # clobber the secondary reader's position; after a promote the secondary
    # resumes from the advanced offset and SKIPS records (silent loss).
    # GROUP_MODE=shared reproduces that failure for the consumer-group test;
    # leave it "distinct" in production.
    group_mode = os.environ.get("GROUP_MODE", "distinct").lower()
    def group_for(cluster):
        return base_group if group_mode == "shared" else f"{base_group}-{cluster}"
    seen = set()
    seen_lock = threading.Lock()

    def reader(bootstrap, cluster):
        group = group_for(cluster)
        conf = base_conf(bootstrap)
        conf.update({"group.id": group, "enable.auto.commit": True,
                     "auto.commit.interval.ms": 1000, "auto.offset.reset": "earliest"})
        c = Consumer(conf)
        c.subscribe([TOPIC])
        sys.stderr.write(f"[{C}/dualread] reader started cluster={cluster} group={group} mode={group_mode}\n")
        sys.stderr.flush()
        while True:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    sys.stderr.write(f"[{C}/dualread/{cluster}] err: {msg.error()}\n")
                    sys.stderr.flush()
                continue
            try:
                payload = json.loads(msg.value())
                seq = payload.get("seq")
                pts = payload.get("produce_ts_ns")
            except Exception:
                seq, pts = None, None
            # Dedup by the app key (seq), not (partition, offset): this absorbs
            # BOTH the dual-read same-record case (same seq on both clusters) AND
            # the explicit-switch producer's boundary re-produce (same seq at a
            # NEW offset on the secondary). seq is the realistic app idempotency
            # key; offset-based dedup would miss the boundary duplicates.
            key = (msg.partition(), seq) if seq is not None else (msg.partition(), msg.offset())
            with seen_lock:
                if key in seen:
                    continue  # already delivered (other cluster or re-produce) -> dedup
                seen.add(key)
            e2e = (now_ns() - pts) / 1e6 if pts else None
            emit({"kind": "consume", "client": C, "role": "dualread",
                  "served_by": cluster, "partition": msg.partition(),
                  "seq": seq, "offset": msg.offset(), "ts_ns": now_ns(),
                  "committed": msg.offset() + 1, "e2e_ms": e2e})

    threads = [
        threading.Thread(target=reader, args=(primary, "primary"), daemon=True),
        threading.Thread(target=reader, args=(secondary, "secondary"), daemon=True),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


if __name__ == "__main__":
    if ROLE == "producer":
        run_producer()
    elif ROLE == "producer_switch":
        run_producer_switch()
    elif ROLE in ("longlived", "fresh"):
        run_consumer(ROLE)
    elif ROLE == "dualread":
        run_dualread()
    else:
        sys.stderr.write(f"unknown ROLE={ROLE}\n")
        sys.exit(2)
