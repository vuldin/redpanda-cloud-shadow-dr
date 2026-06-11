//! Cross-region shadow-DR failover test client (rdkafka / librdkafka).
//!
//! Roles: producer | longlived | fresh | dualread | producer_switch.
//! Same librdkafka engine as Python / Node-confluent. dualread reads BOTH
//! clusters + dedups by seq; producer_switch does the explicit sticky cluster
//! switch + rewind-to-last_acked.

use std::collections::HashSet;
use std::env;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::{Header, Headers, OwnedHeaders, Message};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;

fn envd(k: &str, d: &str) -> String {
    match env::var(k) {
        Ok(v) if !v.is_empty() => v,
        _ => d.to_string(),
    }
}

fn wall_ns() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as i64
}

fn emit(line: &str) {
    println!("{}", line);
}

/// Base config pinned to a specific bootstrap (one cluster).
fn config_for(bootstrap: &str) -> ClientConfig {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", bootstrap);
    let proto = envd("SECURITY_PROTOCOL", "SASL_SSL");
    c.set("security.protocol", &proto);
    if proto.contains("SASL") {
        c.set("sasl.mechanism", envd("SASL_MECHANISM", "SCRAM-SHA-256"));
        c.set("sasl.username", envd("SASL_USERNAME", ""));
        c.set("sasl.password", envd("SASL_PASSWORD", ""));
    }
    if proto.contains("SSL") {
        c.set("ssl.ca.location", envd("TLS_CA_LOCATION", "/etc/ssl/certs/ca-certificates.crt"));
        if let (Ok(cert), Ok(key)) = (env::var("TLS_CERT_LOCATION"), env::var("TLS_KEY_LOCATION")) {
            if !cert.is_empty() && !key.is_empty() {
                c.set("ssl.certificate.location", cert);
                c.set("ssl.key.location", key);
            }
        }
        c.set("ssl.endpoint.identification.algorithm", "https");
    }
    if envd("REBOOTSTRAP_ENABLED", "true") == "true" {
        c.set("metadata.recovery.strategy", "rebootstrap");
        c.set("metadata.recovery.rebootstrap.trigger.ms", envd("REBOOTSTRAP_TRIGGER_MS", "10000"));
    }
    c.set("socket.connection.setup.timeout.ms", envd("CONNECT_TIMEOUT_MS", "3000"));
    c.set("reconnect.backoff.ms", "100");
    c.set("reconnect.backoff.max.ms", "1000");
    c.set("topic.metadata.refresh.interval.ms", envd("METADATA_REFRESH_MS", "5000"));
    c
}

fn base_config() -> ClientConfig {
    config_for(&env::var("BOOTSTRAP_SERVERS").unwrap_or_default())
}

async fn run_producer(client: &str, topic: &str, partition: i32, rate: f64) {
    let mut cfg = base_config();
    cfg.set("acks", "all").set("enable.idempotence", "true");
    let producer: FutureProducer = cfg.create().expect("producer");
    let interval = if rate > 0.0 { Duration::from_secs_f64(1.0 / rate) } else { Duration::ZERO };
    let mut seq: i64 = 0;
    loop {
        let ts = wall_ns();
        let val = format!("{{\"client\":\"{}\",\"partition\":{},\"seq\":{},\"produce_ts_ns\":{}}}", client, partition, seq, ts);
        let ts_str = ts.to_string();
        let rec = FutureRecord::to(topic).partition(partition).key(client).payload(&val)
            .headers(OwnedHeaders::new().insert(Header { key: "produce_ts_ns", value: Some(ts_str.as_str()) }));
        match producer.send(rec, Timeout::After(Duration::from_secs(30))).await {
            Ok((part, offset)) => emit(&format!("{{\"kind\":\"produce\",\"client\":\"{}\",\"role\":\"producer\",\"partition\":{},\"seq\":{},\"status\":\"acked\",\"offset\":{},\"ts_ns\":{}}}", client, part, seq, offset, wall_ns())),
            Err((e, _)) => emit(&format!("{{\"kind\":\"produce\",\"client\":\"{}\",\"role\":\"producer\",\"partition\":{},\"seq\":{},\"status\":\"error\",\"offset\":null,\"ts_ns\":{},\"err\":\"{}\"}}", client, partition, seq, wall_ns(), e.to_string().replace('"', "'"))),
        }
        seq += 1;
        if !interval.is_zero() { tokio::time::sleep(interval).await; }
    }
}

// PRODUCER: explicit sticky cluster switch + rewind-to-last_acked.
async fn run_producer_switch(client: &str, topic: &str, partition: i32, rate: f64) {
    let primary = envd("PRIMARY_SEED", "");
    let secondary = envd("SHADOW_SEED", "");
    let switch_after: i32 = envd("SWITCH_AFTER_FAILURES", "3").parse().unwrap_or(3);
    let msg_timeout = envd("MESSAGE_TIMEOUT_MS", "4000");           // PRIMARY: fast fail -> switch
    let sec_timeout = envd("SECONDARY_MESSAGE_TIMEOUT_MS", "120000"); // SECONDARY: retry through promote, no drop
    let make = |bootstrap: &str, timeout: &str| -> FutureProducer {
        let mut cfg = config_for(bootstrap);
        cfg.set("acks", "all").set("enable.idempotence", "true").set("message.timeout.ms", timeout);
        cfg.create().expect("producer")
    };
    let interval = if rate > 0.0 { Duration::from_secs_f64(1.0 / rate) } else { Duration::ZERO };
    let mut cluster = "primary";
    let mut producer = make(&primary, &msg_timeout);
    let mut switched = false;
    let mut consec_fail = 0i32;
    let mut last_acked: i64 = -1;
    let mut seq: i64 = 0;
    eprintln!("[{}/producer] start cluster=primary switch_after={}", client, switch_after);
    loop {
        if !switched && consec_fail >= switch_after {
            emit(&format!("{{\"kind\":\"switch\",\"client\":\"{}\",\"from\":\"primary\",\"to\":\"secondary\",\"at_seq\":{},\"last_acked\":{},\"ts_ns\":{}}}", client, seq, last_acked, wall_ns()));
            cluster = "secondary"; switched = true; consec_fail = 0;
            producer = make(&secondary, &sec_timeout);
            seq = last_acked + 1; // rewind: re-produce since last ack -> no loss
        }
        let ts = wall_ns();
        let val = format!("{{\"client\":\"{}\",\"partition\":{},\"seq\":{},\"produce_ts_ns\":{}}}", client, partition, seq, ts);
        let ts_str = ts.to_string();
        let rec = FutureRecord::to(topic).partition(partition).key(client).payload(&val)
            .headers(OwnedHeaders::new().insert(Header { key: "produce_ts_ns", value: Some(ts_str.as_str()) }));
        match producer.send(rec, Timeout::After(Duration::from_secs(6))).await {
            Ok((part, offset)) => {
                consec_fail = 0; if seq > last_acked { last_acked = seq; }
                emit(&format!("{{\"kind\":\"produce\",\"client\":\"{}\",\"role\":\"producer\",\"cluster\":\"{}\",\"partition\":{},\"seq\":{},\"status\":\"acked\",\"offset\":{},\"ts_ns\":{}}}", client, cluster, part, seq, offset, wall_ns()));
            }
            Err((e, _)) => {
                consec_fail += 1;
                emit(&format!("{{\"kind\":\"produce\",\"client\":\"{}\",\"role\":\"producer\",\"cluster\":\"{}\",\"partition\":{},\"seq\":{},\"status\":\"error\",\"offset\":null,\"ts_ns\":{},\"err\":\"{}\"}}", client, cluster, partition, seq, wall_ns(), e.to_string().replace('"', "'")));
            }
        }
        seq += 1;
        if !interval.is_zero() { tokio::time::sleep(interval).await; }
    }
}

async fn run_consumer(client: &str, topic: &str, role: &str) {
    let group = match env::var("GROUP") {
        Ok(g) if !g.is_empty() => g,
        _ => if role == "fresh" { format!("{}-fresh-{}", client, envd("RUN_ID", &wall_ns().to_string())) } else { format!("{}-longlived", client) },
    };
    let mut cfg = base_config();
    cfg.set("group.id", &group).set("enable.auto.commit", "true").set("auto.commit.interval.ms", "1000").set("auto.offset.reset", "earliest");
    let consumer: StreamConsumer = cfg.create().expect("consumer");
    consumer.subscribe(&[topic]).expect("subscribe");
    eprintln!("[{}/{}] consuming {} group={}", client, role, topic, group);
    loop {
        match consumer.recv().await {
            Err(e) => eprintln!("[{}/{}] recv err: {}", client, role, e),
            Ok(m) => {
                let payload = m.payload().and_then(|p| std::str::from_utf8(p).ok()).unwrap_or("");
                let v: serde_json::Value = serde_json::from_str(payload).unwrap_or(serde_json::Value::Null);
                let seq = v.get("seq").and_then(|x| x.as_i64()).unwrap_or(-1);
                let pts = v.get("produce_ts_ns").and_then(|x| x.as_i64()).unwrap_or(0);
                let e2e = if pts > 0 { format!("{}", (wall_ns() - pts) as f64 / 1e6) } else { "null".to_string() };
                emit(&format!("{{\"kind\":\"consume\",\"client\":\"{}\",\"role\":\"{}\",\"partition\":{},\"seq\":{},\"offset\":{},\"ts_ns\":{},\"committed\":{},\"e2e_ms\":{}}}", client, role, m.partition(), seq, m.offset(), wall_ns(), m.offset() + 1, e2e));
            }
        }
    }
}

// CONSUMER: read BOTH clusters concurrently, dedup by seq.
async fn run_dualread(client: &str, topic: &str) {
    let base_group = envd("GROUP", &format!("{}-dualread", client));
    // DISTINCT group per cluster is REQUIRED (default): the shadow link syncs all
    // consumer-group offsets, so a SHARED group lets the primary's committed offset
    // clobber the secondary reader -> skip-after-promote silent loss. GROUP_MODE=shared
    // reproduces that for the consumer-group test scenario.
    let group_mode = envd("GROUP_MODE", "distinct").to_lowercase();
    let group_for = |cluster: &str| if group_mode == "shared" { base_group.clone() } else { format!("{}-{}", base_group, cluster) };
    let primary = envd("PRIMARY_SEED", "");
    let secondary = envd("SHADOW_SEED", "");
    let seen: Arc<Mutex<HashSet<(i32, i64)>>> = Arc::new(Mutex::new(HashSet::new()));

    async fn reader(client: String, topic: String, group: String, bootstrap: String, cluster: &'static str, seen: Arc<Mutex<HashSet<(i32, i64)>>>) {
        let mut cfg = config_for(&bootstrap);
        cfg.set("group.id", &group).set("enable.auto.commit", "true").set("auto.commit.interval.ms", "1000").set("auto.offset.reset", "earliest");
        let consumer: StreamConsumer = cfg.create().expect("consumer");
        consumer.subscribe(&[topic.as_str()]).expect("subscribe");
        eprintln!("[{}/dualread] reader cluster={} group={}", client, cluster, group);
        loop {
            match consumer.recv().await {
                Err(e) => eprintln!("[{}/dualread/{}] recv err: {}", client, cluster, e),
                Ok(m) => {
                    let payload = m.payload().and_then(|p| std::str::from_utf8(p).ok()).unwrap_or("");
                    let v: serde_json::Value = serde_json::from_str(payload).unwrap_or(serde_json::Value::Null);
                    let seq = v.get("seq").and_then(|x| x.as_i64()).unwrap_or(-1);
                    let key = (m.partition(), seq);
                    { let mut s = seen.lock().unwrap(); if seq >= 0 && s.contains(&key) { continue; } if seq >= 0 { s.insert(key); } }
                    let pts = v.get("produce_ts_ns").and_then(|x| x.as_i64()).unwrap_or(0);
                    let e2e = if pts > 0 { format!("{}", (wall_ns() - pts) as f64 / 1e6) } else { "null".to_string() };
                    emit(&format!("{{\"kind\":\"consume\",\"client\":\"{}\",\"role\":\"dualread\",\"served_by\":\"{}\",\"partition\":{},\"seq\":{},\"offset\":{},\"ts_ns\":{},\"committed\":{},\"e2e_ms\":{}}}", client, cluster, m.partition(), seq, m.offset(), wall_ns(), m.offset() + 1, e2e));
                }
            }
        }
    }
    let t1 = tokio::spawn(reader(client.to_string(), topic.to_string(), group_for("primary"), primary, "primary", seen.clone()));
    let t2 = tokio::spawn(reader(client.to_string(), topic.to_string(), group_for("secondary"), secondary, "secondary", seen.clone()));
    let _ = tokio::join!(t1, t2);
}

#[tokio::main]
async fn main() {
    let client = envd("CLIENT_NAME", "rust");
    let role = envd("ROLE", "producer");
    let topic = envd("TOPIC", "dr-test");
    let partition: i32 = envd("PARTITION", "0").parse().unwrap_or(0);
    let rate: f64 = envd("RATE_PER_SEC", "50").parse().unwrap_or(50.0);
    match role.as_str() {
        "producer" => run_producer(&client, &topic, partition, rate).await,
        "producer_switch" => run_producer_switch(&client, &topic, partition, rate).await,
        "dualread" => run_dualread(&client, &topic).await,
        "longlived" | "fresh" => run_consumer(&client, &topic, &role).await,
        _ => { eprintln!("unknown ROLE={}", role); std::process::exit(2); }
    }
}
