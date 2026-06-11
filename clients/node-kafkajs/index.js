// Cross-region shadow-DR failover test client (kafkajs).
//
// Roles: producer | longlived | fresh | dualread | producer_switch.
// kafkajs has NO native KIP-899/1102 rebootstrap, so its failover MUST be done
// by the application: dualread (read both clusters) for consumers and an
// explicit sticky switch for producers. kafkajs has no native cross-cluster
// rebootstrap, so app-level logic is required to fail over.
const fs = require('fs');
const { Kafka, Partitioners, logLevel } = require('kafkajs');

const C = process.env.CLIENT_NAME || 'node-kafkajs';
const ROLE = process.env.ROLE || 'producer';
const TOPIC = process.env.TOPIC || 'dr-test';
const PARTITION = parseInt(process.env.PARTITION || '0', 10);
const RATE = parseFloat(process.env.RATE_PER_SEC || '50');
const SWITCH_AFTER = parseInt(process.env.SWITCH_AFTER_FAILURES || '3', 10);
// kafkajs has no hard per-send deadline; against NACL-dropped brokers its
// internal connection/metadata retries can stall a send for tens of seconds,
// so consecFail climbs slowly and the switch fires late (the 54s RTO outlier).
// Bound it at the APP layer (we change the app, not the library): race each
// send against a deadline. SHORT on the primary so the switch fires fast; LONG
// on the secondary so rewound records retry THROUGH the promote (no drop).
const SEND_TIMEOUT_MS = parseInt(process.env.SEND_TIMEOUT_MS || '4000', 10);
const SECONDARY_SEND_TIMEOUT_MS = parseInt(process.env.SECONDARY_SEND_TIMEOUT_MS || '120000', 10);
function sendWithTimeout(producer, payload, timeoutMs) {
  let t;
  const timeout = new Promise((_, rej) => { t = setTimeout(() => rej(new Error(`send timeout ${timeoutMs}ms`)), timeoutMs); });
  return Promise.race([producer.send(payload), timeout]).finally(() => clearTimeout(t));
}
const PRIMARY = process.env.PRIMARY_SEED || '';
const SHADOW = process.env.SHADOW_SEED || '';

const nowNs = () => Date.now() * 1e6;
const emit = (o) => process.stdout.write(JSON.stringify(o) + '\n');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function buildKafka(brokers) {
  const proto = process.env.SECURITY_PROTOCOL || 'SASL_SSL';
  let ssl = false;
  if (proto.includes('SSL')) {
    const ca = process.env.TLS_CA_LOCATION || '/etc/ssl/certs/ca-certificates.crt';
    ssl = fs.existsSync(ca) ? { ca: [fs.readFileSync(ca)] } : true;
    const cert = process.env.TLS_CERT_LOCATION, key = process.env.TLS_KEY_LOCATION;
    if (cert && key && fs.existsSync(cert)) {
      ssl = Object.assign(typeof ssl === 'object' ? ssl : {}, {
        cert: fs.readFileSync(cert), key: fs.readFileSync(key),
      });
    }
  }
  const sasl = proto.includes('SASL')
    ? { mechanism: (process.env.SASL_MECHANISM || 'scram-sha-256').toLowerCase(),
        username: process.env.SASL_USERNAME || '', password: process.env.SASL_PASSWORD || '' }
    : undefined;
  return new Kafka({
    clientId: C,
    brokers: (brokers || process.env.BOOTSTRAP_SERVERS || '').split(',').filter(Boolean),
    ssl, sasl, logLevel: logLevel.NOTHING,
    // Fast-failover knobs (deploy-time): fail a request quickly so the explicit
    // switch / dual-read reacts in seconds, not the 30s default.
    connectionTimeout: parseInt(process.env.CONNECT_TIMEOUT_MS || '3000', 10),
    requestTimeout: parseInt(process.env.REQUEST_TIMEOUT_MS || '5000', 10),
    retry: { retries: 2, initialRetryTime: 200, maxRetryTime: 1000 },
  });
}

async function runProducer() {
  const producer = buildKafka().producer({ createPartitioner: Partitioners.DefaultPartitioner });
  await producer.connect();
  let seq = 0;
  for (;;) {
    const ts = nowNs();
    const value = JSON.stringify({ client: C, partition: PARTITION, seq, produce_ts_ns: ts });
    try {
      const md = await producer.send({ topic: TOPIC, acks: -1,
        messages: [{ key: C, value, partition: PARTITION, headers: { produce_ts_ns: String(ts) } }] });
      emit({ kind: 'produce', client: C, role: 'producer', partition: md[0].partition, seq,
             status: 'acked', offset: Number(md[0].baseOffset), ts_ns: nowNs() });
    } catch (e) {
      emit({ kind: 'produce', client: C, role: 'producer', partition: PARTITION, seq,
             status: 'error', offset: null, ts_ns: nowNs(), err: String(e && e.message || e) });
    }
    seq++;
    if (RATE > 0) await sleep(1000 / RATE);
  }
}

// PRODUCER: explicit sticky cluster switch + rewind-to-last_acked.
async function runProducerSwitch() {
  let cluster = 'primary', seed = PRIMARY, switched = false, consecFail = 0, lastAcked = -1;
  let producer = buildKafka(seed).producer({ createPartitioner: Partitioners.DefaultPartitioner });
  await producer.connect();
  process.stderr.write(`[${C}/producer] start cluster=primary switch_after=${SWITCH_AFTER}\n`);
  let seq = 0;
  for (;;) {
    if (!switched && consecFail >= SWITCH_AFTER) {
      emit({ kind: 'switch', client: C, from: 'primary', to: 'secondary', at_seq: seq, last_acked: lastAcked, ts_ns: nowNs() });
      try { await producer.disconnect(); } catch (_) {}
      cluster = 'secondary'; seed = SHADOW; switched = true; consecFail = 0;
      producer = buildKafka(seed).producer({ createPartitioner: Partitioners.DefaultPartitioner });
      await producer.connect();
      seq = lastAcked + 1; // rewind: re-produce since last ack -> no loss
    }
    const ts = nowNs();
    const value = JSON.stringify({ client: C, partition: PARTITION, seq, produce_ts_ns: ts });
    try {
      const timeoutMs = cluster === 'primary' ? SEND_TIMEOUT_MS : SECONDARY_SEND_TIMEOUT_MS;
      const md = await sendWithTimeout(producer, { topic: TOPIC, acks: -1,
        messages: [{ key: C, value, partition: PARTITION, headers: { produce_ts_ns: String(ts) } }] }, timeoutMs);
      consecFail = 0; if (seq > lastAcked) lastAcked = seq;
      emit({ kind: 'produce', client: C, role: 'producer', cluster, partition: md[0].partition, seq,
             status: 'acked', offset: Number(md[0].baseOffset), ts_ns: nowNs() });
      seq++;
      if (RATE > 0) await sleep(1000 / RATE);
    } catch (e) {
      consecFail++;
      emit({ kind: 'produce', client: C, role: 'producer', cluster, partition: PARTITION, seq,
             status: 'error', offset: null, ts_ns: nowNs(), err: String(e && e.message || e) });
      await sleep(200);
    }
  }
}

async function runConsumer(role) {
  const groupId = process.env.GROUP ||
    (role === 'fresh' ? `${C}-fresh-${process.env.RUN_ID || Date.now()}` : `${C}-longlived`);
  const consumer = buildKafka().consumer({ groupId });
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });
  await consumer.run({ eachMessage: async ({ partition, message }) => {
    let v = {}; try { v = JSON.parse(message.value.toString()); } catch (_) {}
    const e2e = v.produce_ts_ns ? (nowNs() - v.produce_ts_ns) / 1e6 : null;
    emit({ kind: 'consume', client: C, role, partition, seq: v.seq, offset: Number(message.offset),
           ts_ns: nowNs(), committed: Number(message.offset) + 1, e2e_ms: e2e });
  } });
}

// CONSUMER: read BOTH clusters concurrently, dedup by seq.
async function runDualread() {
  const baseGroup = process.env.GROUP || `${C}-dualread`;
  // DISTINCT group per cluster is REQUIRED (default): the shadow link syncs all
  // consumer-group offsets, so a SHARED group lets the primary's committed offset
  // clobber the secondary reader -> skip-after-promote silent loss. GROUP_MODE=shared
  // reproduces that for the consumer-group test scenario.
  const mode = (process.env.GROUP_MODE || 'distinct').toLowerCase();
  const groupFor = (c) => (mode === 'shared' ? baseGroup : `${baseGroup}-${c}`);
  const seen = new Set();
  async function reader(seed, clusterName) {
    const groupId = groupFor(clusterName);
    const consumer = buildKafka(seed).consumer({ groupId });
    await consumer.connect();
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true });
    process.stderr.write(`[${C}/dualread] reader cluster=${clusterName} group=${groupId} mode=${mode}\n`);
    await consumer.run({ eachMessage: async ({ partition, message }) => {
      let v = {}; try { v = JSON.parse(message.value.toString()); } catch (_) {}
      const key = v.seq != null ? `${partition}-${v.seq}` : `${partition}-o${message.offset}`;
      if (seen.has(key)) return;        // dedup across clusters / re-produce
      seen.add(key);
      const e2e = v.produce_ts_ns ? (nowNs() - v.produce_ts_ns) / 1e6 : null;
      emit({ kind: 'consume', client: C, role: 'dualread', served_by: clusterName, partition,
             seq: v.seq, offset: Number(message.offset), ts_ns: nowNs(),
             committed: Number(message.offset) + 1, e2e_ms: e2e });
    } });
  }
  await Promise.all([reader(PRIMARY, 'primary'), reader(SHADOW, 'secondary')]);
}

(async () => {
  if (ROLE === 'producer') await runProducer();
  else if (ROLE === 'producer_switch') await runProducerSwitch();
  else if (ROLE === 'dualread') await runDualread();
  else if (ROLE === 'longlived' || ROLE === 'fresh') await runConsumer(ROLE);
  else { process.stderr.write(`unknown ROLE=${ROLE}\n`); process.exit(2); }
})().catch((e) => { process.stderr.write(String(e) + '\n'); process.exit(1); });
