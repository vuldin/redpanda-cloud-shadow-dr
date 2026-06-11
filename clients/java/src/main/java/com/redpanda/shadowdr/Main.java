package com.redpanda.shadowdr;

import java.time.Instant;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Cross-region shadow-DR failover test client (kafka-clients 3.9).
 * Roles: producer | longlived | fresh | dualread | producer_switch.
 * dualread reads BOTH clusters + dedups by seq (no topic-ID stall, no
 * epoch-collision exposure - each reader is a normal single-cluster consumer).
 * producer_switch does the explicit sticky cluster switch + rewind-to-last_acked.
 */
public class Main {
  static final String C = env("CLIENT_NAME", "java");
  static final String ROLE = env("ROLE", "producer");
  static final String TOPIC = env("TOPIC", "dr-test");
  static final int PARTITION = Integer.parseInt(env("PARTITION", "0"));
  static final double RATE = Double.parseDouble(env("RATE_PER_SEC", "50"));
  static final int SWITCH_AFTER = Integer.parseInt(env("SWITCH_AFTER_FAILURES", "3"));
  static final String PRIMARY = env("PRIMARY_SEED", "");
  static final String SHADOW = env("SHADOW_SEED", "");

  static String env(String k, String d) {
    String v = System.getenv(k);
    return (v == null || v.isEmpty()) ? d : v;
  }

  static long wallNs() {
    Instant n = Instant.now();
    return n.getEpochSecond() * 1_000_000_000L + n.getNano();
  }

  static synchronized void emit(String line) {
    System.out.println(line);
    System.out.flush();
  }

  static String jstr(String s) {
    return s == null ? "null" : "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
  }

  static void addSecurity(Properties p) {
    String proto = env("SECURITY_PROTOCOL", "SASL_SSL");
    p.put("security.protocol", proto);
    if (proto.contains("SASL")) {
      p.put("sasl.mechanism", env("SASL_MECHANISM", "SCRAM-SHA-256"));
      String u = env("SASL_USERNAME", "");
      String pw = env("SASL_PASSWORD", "");
      p.put("sasl.jaas.config",
          "org.apache.kafka.common.security.scram.ScramLoginModule required "
              + "username=\"" + u + "\" password=\"" + pw + "\";");
    }
    if (env("REBOOTSTRAP_ENABLED", "true").equals("true")) {
      p.put("metadata.recovery.strategy", "rebootstrap");                 // KIP-899
      p.put("metadata.recovery.rebootstrap.trigger.ms",
          env("REBOOTSTRAP_TRIGGER_MS", "10000"));                        // KIP-1102
    }
    p.put("reconnect.backoff.ms", "100");
    p.put("reconnect.backoff.max.ms", "1000");
    p.put("socket.connection.setup.timeout.ms", env("CONNECT_TIMEOUT_MS", "3000"));
  }

  static Properties producerProps(String bootstrap, boolean fast) {
    Properties p = new Properties();
    p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    p.put(ProducerConfig.ACKS_CONFIG, "all");
    p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    p.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
    p.put(ProducerConfig.METADATA_MAX_AGE_CONFIG, Integer.parseInt(env("METADATA_REFRESH_MS", "5000")));
    if (fast) {
      // Fail records + send() fast so the explicit switch triggers quickly.
      p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, Integer.parseInt(env("MESSAGE_TIMEOUT_MS", "4000")));
      p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000);
      p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 4000);
    } else {
      p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 300000);
    }
    addSecurity(p);
    return p;
  }

  static Properties consumerProps(String bootstrap, String group) {
    Properties p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    p.put(ConsumerConfig.GROUP_ID_CONFIG, group);
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
    p.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 1000);
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    p.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, Integer.parseInt(env("METADATA_REFRESH_MS", "5000")));
    addSecurity(p);
    return p;
  }

  static void runProducer() {
    KafkaProducer<String, String> prod = new KafkaProducer<>(producerProps(System.getenv("BOOTSTRAP_SERVERS"), false));
    long intervalNs = RATE > 0 ? (long) (1_000_000_000L / RATE) : 0;
    long seq = 0;
    while (true) {
      long ts = wallNs();
      String val = "{\"client\":" + jstr(C) + ",\"partition\":" + PARTITION
          + ",\"seq\":" + seq + ",\"produce_ts_ns\":" + ts + "}";
      ProducerRecord<String, String> rec = new ProducerRecord<>(TOPIC, PARTITION, C, val);
      rec.headers().add("produce_ts_ns", Long.toString(ts).getBytes());
      final long sentSeq = seq;
      prod.send(rec, (md, ex) -> {
        if (ex != null)
          emit("{\"kind\":\"produce\",\"client\":" + jstr(C) + ",\"role\":\"producer\",\"partition\":"
              + PARTITION + ",\"seq\":" + sentSeq + ",\"status\":\"error\",\"offset\":null,\"ts_ns\":"
              + wallNs() + ",\"err\":" + jstr(ex.getMessage()) + "}");
        else
          emit("{\"kind\":\"produce\",\"client\":" + jstr(C) + ",\"role\":\"producer\",\"partition\":"
              + md.partition() + ",\"seq\":" + sentSeq + ",\"status\":\"acked\",\"offset\":"
              + md.offset() + ",\"ts_ns\":" + wallNs() + "}");
      });
      seq++;
      sleepNs(intervalNs);
    }
  }

  // PRODUCER: explicit sticky cluster switch + rewind-to-last_acked.
  static void runProducerSwitch() {
    final AtomicInteger consecFail = new AtomicInteger(0);
    final AtomicLong lastAcked = new AtomicLong(-1);
    final String[] cluster = {"primary"};
    KafkaProducer<String, String> prod = new KafkaProducer<>(producerProps(PRIMARY, true));
    boolean switched = false;
    long intervalNs = RATE > 0 ? (long) (1_000_000_000L / RATE) : 0;
    long seq = 0;
    System.err.println("[" + C + "/producer] start cluster=primary switch_after=" + SWITCH_AFTER);
    while (true) {
      if (!switched && consecFail.get() >= SWITCH_AFTER) {
        emit("{\"kind\":\"switch\",\"client\":" + jstr(C) + ",\"from\":\"primary\",\"to\":\"secondary\",\"at_seq\":"
            + seq + ",\"last_acked\":" + lastAcked.get() + ",\"ts_ns\":" + wallNs() + "}");
        try { prod.close(Duration.ofSeconds(2)); } catch (Exception ignored) { }
        cluster[0] = "secondary"; switched = true; consecFail.set(0);
        prod = new KafkaProducer<>(producerProps(SHADOW, false)); // long delivery.timeout: retry through promote, no drop
        seq = lastAcked.get() + 1; // rewind: re-produce since last ack -> no loss
      }
      long ts = wallNs();
      String val = "{\"client\":" + jstr(C) + ",\"partition\":" + PARTITION
          + ",\"seq\":" + seq + ",\"produce_ts_ns\":" + ts + "}";
      ProducerRecord<String, String> rec = new ProducerRecord<>(TOPIC, PARTITION, C, val);
      rec.headers().add("produce_ts_ns", Long.toString(ts).getBytes());
      final long sentSeq = seq;
      try {
        prod.send(rec, (md, ex) -> {
          if (ex != null) {
            consecFail.incrementAndGet();
            emit("{\"kind\":\"produce\",\"client\":" + jstr(C) + ",\"role\":\"producer\",\"cluster\":" + jstr(cluster[0])
                + ",\"partition\":" + PARTITION + ",\"seq\":" + sentSeq + ",\"status\":\"error\",\"offset\":null,\"ts_ns\":"
                + wallNs() + ",\"err\":" + jstr(ex.getMessage()) + "}");
          } else {
            consecFail.set(0);
            lastAcked.accumulateAndGet(sentSeq, Math::max);
            emit("{\"kind\":\"produce\",\"client\":" + jstr(C) + ",\"role\":\"producer\",\"cluster\":" + jstr(cluster[0])
                + ",\"partition\":" + md.partition() + ",\"seq\":" + sentSeq + ",\"status\":\"acked\",\"offset\":"
                + md.offset() + ",\"ts_ns\":" + wallNs() + "}");
          }
        });
        seq++;
        sleepNs(intervalNs);
      } catch (Exception e) {  // send() can throw (TimeoutException) when the cluster is down
        consecFail.incrementAndGet();
        emit("{\"kind\":\"produce\",\"client\":" + jstr(C) + ",\"role\":\"producer\",\"cluster\":" + jstr(cluster[0])
            + ",\"partition\":" + PARTITION + ",\"seq\":" + sentSeq + ",\"status\":\"error\",\"offset\":null,\"ts_ns\":"
            + wallNs() + ",\"err\":" + jstr(e.getMessage()) + "}");
        try { Thread.sleep(200); } catch (InterruptedException ignored) { }
      }
    }
  }

  static void runConsumer(String role) {
    String group = env("GROUP", role.equals("fresh")
        ? C + "-fresh-" + env("RUN_ID", Long.toString(wallNs())) : C + "-longlived");
    KafkaConsumer<String, String> con = new KafkaConsumer<>(consumerProps(System.getenv("BOOTSTRAP_SERVERS"), group));
    con.subscribe(List.of(TOPIC));
    System.err.println("[" + C + "/" + role + "] consuming " + TOPIC + " group=" + group);
    while (true) {
      ConsumerRecords<String, String> recs = con.poll(Duration.ofSeconds(1));
      for (ConsumerRecord<String, String> r : recs) {
        long seq = extractLong(r.value(), "seq");
        long pts = extractLong(r.value(), "produce_ts_ns");
        String e2e = pts > 0 ? Double.toString((wallNs() - pts) / 1e6) : "null";
        emit("{\"kind\":\"consume\",\"client\":" + jstr(C) + ",\"role\":" + jstr(role)
            + ",\"partition\":" + r.partition() + ",\"seq\":" + seq + ",\"offset\":" + r.offset()
            + ",\"ts_ns\":" + wallNs() + ",\"committed\":" + (r.offset() + 1) + ",\"e2e_ms\":" + e2e + "}");
      }
    }
  }

  // CONSUMER: read BOTH clusters concurrently, dedup by seq.
  static void runDualread() throws InterruptedException {
    final String baseGroup = env("GROUP", C + "-dualread");
    // DISTINCT group per cluster is REQUIRED (default): the shadow link syncs all
    // consumer-group offsets, so a SHARED group lets the primary's committed offset
    // clobber the secondary reader -> skip-after-promote silent loss. GROUP_MODE=shared
    // reproduces that for the consumer-group test scenario.
    final String mode = env("GROUP_MODE", "distinct").toLowerCase();
    final String pg = mode.equals("shared") ? baseGroup : baseGroup + "-primary";
    final String sg = mode.equals("shared") ? baseGroup : baseGroup + "-secondary";
    final Set<String> seen = ConcurrentHashMap.newKeySet();
    Runnable primary = () -> dualReader(PRIMARY, "primary", pg, seen);
    Runnable secondary = () -> dualReader(SHADOW, "secondary", sg, seen);
    Thread t1 = new Thread(primary, "reader-primary");
    Thread t2 = new Thread(secondary, "reader-secondary");
    t1.start(); t2.start();
    t1.join(); t2.join();
  }

  static void dualReader(String bootstrap, String clusterName, String group, Set<String> seen) {
    KafkaConsumer<String, String> con = new KafkaConsumer<>(consumerProps(bootstrap, group));
    con.subscribe(List.of(TOPIC));
    System.err.println("[" + C + "/dualread] reader cluster=" + clusterName + " group=" + group);
    while (true) {
      ConsumerRecords<String, String> recs = con.poll(Duration.ofSeconds(1));
      for (ConsumerRecord<String, String> r : recs) {
        long seq = extractLong(r.value(), "seq");
        String key = r.partition() + "-" + (seq >= 0 ? "s" + seq : "o" + r.offset());
        if (!seen.add(key)) continue;  // already delivered by the other cluster / re-produce
        long pts = extractLong(r.value(), "produce_ts_ns");
        String e2e = pts > 0 ? Double.toString((wallNs() - pts) / 1e6) : "null";
        emit("{\"kind\":\"consume\",\"client\":" + jstr(C) + ",\"role\":\"dualread\",\"served_by\":" + jstr(clusterName)
            + ",\"partition\":" + r.partition() + ",\"seq\":" + seq + ",\"offset\":" + r.offset()
            + ",\"ts_ns\":" + wallNs() + ",\"committed\":" + (r.offset() + 1) + ",\"e2e_ms\":" + e2e + "}");
      }
    }
  }

  static void sleepNs(long intervalNs) {
    if (intervalNs > 0) {
      try { Thread.sleep(intervalNs / 1_000_000L, (int) (intervalNs % 1_000_000L)); }
      catch (InterruptedException ignored) { }
    }
  }

  static long extractLong(String json, String key) {
    if (json == null) return -1;
    String needle = "\"" + key + "\":";
    int i = json.indexOf(needle);
    if (i < 0) return -1;
    int j = i + needle.length();
    int k = j;
    while (k < json.length() && (Character.isDigit(json.charAt(k)) || json.charAt(k) == '-')) k++;
    try { return Long.parseLong(json.substring(j, k)); } catch (Exception e) { return -1; }
  }

  public static void main(String[] args) throws Exception {
    switch (ROLE) {
      case "producer": runProducer(); break;
      case "producer_switch": runProducerSwitch(); break;
      case "dualread": runDualread(); break;
      case "longlived": case "fresh": runConsumer(ROLE); break;
      default: System.err.println("unknown ROLE=" + ROLE); System.exit(2);
    }
  }
}
