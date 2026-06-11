// Cross-region shadow-DR failover test client (@confluentinc/kafka-javascript,
// librdkafka-backed). Roles: producer | longlived | fresh | dualread |
// producer_switch. Same librdkafka engine as Python/Rust. dualread reads both
// clusters + dedups by seq; producer_switch does the explicit sticky switch.
const fs = require('fs');
const Kafka = require('@confluentinc/kafka-javascript');

const C = process.env.CLIENT_NAME || 'node-confluent';
const ROLE = process.env.ROLE || 'producer';
const TOPIC = process.env.TOPIC || 'dr-test';
const PARTITION = parseInt(process.env.PARTITION || '0', 10);
const RATE = parseFloat(process.env.RATE_PER_SEC || '50');
const SWITCH_AFTER = parseInt(process.env.SWITCH_AFTER_FAILURES || '3', 10);
const PRIMARY = process.env.PRIMARY_SEED || '';
const SHADOW = process.env.SHADOW_SEED || '';

const nowNs = () => Date.now() * 1e6;
const emit = (o) => process.stdout.write(JSON.stringify(o) + '\n');

function rdkafkaConf(bootstrap, extra) {
  const proto = process.env.SECURITY_PROTOCOL || 'SASL_SSL';
  const conf = { 'bootstrap.servers': bootstrap || process.env.BOOTSTRAP_SERVERS || '', 'security.protocol': proto };
  if (proto.includes('SASL')) {
    conf['sasl.mechanism'] = process.env.SASL_MECHANISM || 'SCRAM-SHA-256';
    conf['sasl.username'] = process.env.SASL_USERNAME || '';
    conf['sasl.password'] = process.env.SASL_PASSWORD || '';
  }
  if (proto.includes('SSL')) {
    conf['ssl.ca.location'] = process.env.TLS_CA_LOCATION || '/etc/ssl/certs/ca-certificates.crt';
    if (process.env.TLS_CERT_LOCATION && process.env.TLS_KEY_LOCATION) {
      conf['ssl.certificate.location'] = process.env.TLS_CERT_LOCATION;
      conf['ssl.key.location'] = process.env.TLS_KEY_LOCATION;
    }
  }
  if ((process.env.REBOOTSTRAP_ENABLED || 'true') === 'true') {
    conf['metadata.recovery.strategy'] = 'rebootstrap';
    conf['metadata.recovery.rebootstrap.trigger.ms'] = parseInt(process.env.REBOOTSTRAP_TRIGGER_MS || '10000', 10);
  }
  conf['socket.connection.setup.timeout.ms'] = parseInt(process.env.CONNECT_TIMEOUT_MS || '3000', 10);
  conf['reconnect.backoff.ms'] = 100;
  conf['reconnect.backoff.max.ms'] = 1000;
  conf['topic.metadata.refresh.interval.ms'] = parseInt(process.env.METADATA_REFRESH_MS || '5000', 10);
  return Object.assign(conf, extra || {});
}

function runProducer() {
  const producer = new Kafka.Producer(rdkafkaConf(null, { dr_cb: true, 'enable.idempotence': true }));
  producer.setPollInterval(100);
  let seq = 0;
  producer.on('delivery-report', (err, report) => {
    const s = report && report.opaque;
    if (err) emit({ kind: 'produce', client: C, role: 'producer', partition: PARTITION, seq: s, status: 'error', offset: null, ts_ns: nowNs(), err: String(err.message || err) });
    else emit({ kind: 'produce', client: C, role: 'producer', partition: report.partition, seq: s, status: 'acked', offset: Number(report.offset), ts_ns: nowNs() });
  });
  producer.on('event.error', (e) => process.stderr.write('producer err: ' + e + '\n'));
  producer.connect();
  producer.on('ready', () => {
    const tick = () => {
      const ts = nowNs();
      const value = Buffer.from(JSON.stringify({ client: C, partition: PARTITION, seq, produce_ts_ns: ts }));
      try { producer.produce(TOPIC, PARTITION, value, C, Date.now(), seq, [{ produce_ts_ns: Buffer.from(String(ts)) }]); }
      catch (e) { emit({ kind: 'produce', client: C, role: 'producer', partition: PARTITION, seq, status: 'error', offset: null, ts_ns: nowNs(), err: String(e.message || e) }); }
      seq++;
      setTimeout(tick, RATE > 0 ? 1000 / RATE : 0);
    };
    tick();
  });
}

// PRODUCER: explicit sticky cluster switch + rewind-to-last_acked.
function runProducerSwitch() {
  const st = { cluster: 'primary', switched: false, consecFail: 0, lastAcked: -1, seq: 0, producer: null };
  function makeProducer(bootstrap) {
    const p = new Kafka.Producer(rdkafkaConf(bootstrap, { dr_cb: true, 'enable.idempotence': true,
      'message.timeout.ms': parseInt(process.env.MESSAGE_TIMEOUT_MS || '4000', 10) }));
    p.setPollInterval(100);
    p.on('delivery-report', (err, report) => {
      const s = report && report.opaque;
      if (err) { st.consecFail++; emit({ kind: 'produce', client: C, role: 'producer', cluster: st.cluster, partition: PARTITION, seq: s, status: 'error', offset: null, ts_ns: nowNs(), err: String(err.message || err) }); }
      else { st.consecFail = 0; if (s > st.lastAcked) st.lastAcked = s; emit({ kind: 'produce', client: C, role: 'producer', cluster: st.cluster, partition: report.partition, seq: s, status: 'acked', offset: Number(report.offset), ts_ns: nowNs() }); }
    });
    p.on('event.error', (e) => process.stderr.write('producer err: ' + e + '\n'));
    return p;
  }
  st.producer = makeProducer(PRIMARY);
  st.producer.connect();
  process.stderr.write(`[${C}/producer] start cluster=primary switch_after=${SWITCH_AFTER}\n`);
  st.producer.on('ready', () => {
    const tick = () => {
      if (!st.switched && st.consecFail >= SWITCH_AFTER) {
        emit({ kind: 'switch', client: C, from: 'primary', to: 'secondary', at_seq: st.seq, last_acked: st.lastAcked, ts_ns: nowNs() });
        try { st.producer.disconnect(); } catch (_) {}
        st.cluster = 'secondary'; st.switched = true; st.consecFail = 0; st.seq = st.lastAcked + 1;
        st.producer = makeProducer(SHADOW);
        st.producer.connect();
        st.producer.on('ready', () => setTimeout(tick, 200));
        return; // resume on the new producer's ready
      }
      const ts = nowNs();
      const value = Buffer.from(JSON.stringify({ client: C, partition: PARTITION, seq: st.seq, produce_ts_ns: ts }));
      try { st.producer.produce(TOPIC, PARTITION, value, C, Date.now(), st.seq, [{ produce_ts_ns: Buffer.from(String(ts)) }]); }
      catch (e) { st.consecFail++; emit({ kind: 'produce', client: C, role: 'producer', cluster: st.cluster, partition: PARTITION, seq: st.seq, status: 'error', offset: null, ts_ns: nowNs(), err: String(e.message || e) }); }
      st.seq++;
      setTimeout(tick, RATE > 0 ? 1000 / RATE : 0);
    };
    tick();
  });
}

function runConsumer(role) {
  const group = process.env.GROUP || (role === 'fresh' ? `${C}-fresh-${process.env.RUN_ID || Date.now()}` : `${C}-longlived`);
  const consumer = new Kafka.KafkaConsumer(rdkafkaConf(null, { 'group.id': group, 'enable.auto.commit': true }), { 'auto.offset.reset': 'earliest' });
  consumer.on('event.error', (e) => process.stderr.write('consumer err: ' + e + '\n'));
  consumer.connect();
  consumer.on('ready', () => { consumer.subscribe([TOPIC]); consumer.consume(); });
  consumer.on('data', (m) => {
    let v = {}; try { v = JSON.parse(m.value.toString()); } catch (_) {}
    const e2e = v.produce_ts_ns ? (nowNs() - v.produce_ts_ns) / 1e6 : null;
    emit({ kind: 'consume', client: C, role, partition: m.partition, seq: v.seq, offset: Number(m.offset), ts_ns: nowNs(), committed: Number(m.offset) + 1, e2e_ms: e2e });
  });
}

// CONSUMER: read BOTH clusters concurrently, dedup by seq.
function runDualread() {
  const baseGroup = process.env.GROUP || `${C}-dualread`;
  // DISTINCT group per cluster is REQUIRED (default): the shadow link syncs all
  // consumer-group offsets, so a SHARED group lets the primary's committed offset
  // clobber the secondary reader -> skip-after-promote silent loss. GROUP_MODE=shared
  // reproduces that for the consumer-group test scenario.
  const mode = (process.env.GROUP_MODE || 'distinct').toLowerCase();
  const groupFor = (c) => (mode === 'shared' ? baseGroup : `${baseGroup}-${c}`);
  const seen = new Set();
  function reader(bootstrap, clusterName) {
    const group = groupFor(clusterName);
    const consumer = new Kafka.KafkaConsumer(rdkafkaConf(bootstrap, { 'group.id': group, 'enable.auto.commit': true }), { 'auto.offset.reset': 'earliest' });
    consumer.on('event.error', (e) => process.stderr.write(`[${C}/dualread/${clusterName}] err: ` + e + '\n'));
    consumer.connect();
    consumer.on('ready', () => { consumer.subscribe([TOPIC]); consumer.consume(); process.stderr.write(`[${C}/dualread] reader cluster=${clusterName} group=${group} mode=${mode}\n`); });
    consumer.on('data', (m) => {
      let v = {}; try { v = JSON.parse(m.value.toString()); } catch (_) {}
      const key = v.seq != null ? `${m.partition}-${v.seq}` : `${m.partition}-o${m.offset}`;
      if (seen.has(key)) return;
      seen.add(key);
      const e2e = v.produce_ts_ns ? (nowNs() - v.produce_ts_ns) / 1e6 : null;
      emit({ kind: 'consume', client: C, role: 'dualread', served_by: clusterName, partition: m.partition, seq: v.seq, offset: Number(m.offset), ts_ns: nowNs(), committed: Number(m.offset) + 1, e2e_ms: e2e });
    });
  }
  reader(PRIMARY, 'primary');
  reader(SHADOW, 'secondary');
}

// node-rdkafka's connect() runs in a background thread; before the 'ready'
// event fires nothing keeps node's libuv event loop alive, so the process can
// exit 0 silently before it ever connects. This keepalive timer holds the loop
// open so connect() can complete (and any 'event.error' is actually surfaced).
setInterval(() => {}, 1 << 30);

if (ROLE === 'producer') runProducer();
else if (ROLE === 'producer_switch') runProducerSwitch();
else if (ROLE === 'dualread') runDualread();
else if (ROLE === 'longlived' || ROLE === 'fresh') runConsumer(ROLE);
else { process.stderr.write(`unknown ROLE=${ROLE}\n`); process.exit(2); }
