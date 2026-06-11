# RPCN (Redpanda Connect) DR client

The same DR pattern as the other clients in `clients/`, expressed as Redpanda
Connect pipelines instead of application code. Unlike the code clients, RPCN has
**no Dockerfile or build step** -- it runs the stock Connect binary
(`docker.redpanda.com/redpandadata/connect`) with one of these config files
mounted.

| File | Role | Pattern |
|---|---|---|
| [`consumer-dualread.yaml`](consumer-dualread.yaml) | consumer | **dual-read**: one `kafka_franz` input per cluster (DISTINCT consumer group each), dedup by the app key `seq` |
| [`producer.yaml`](producer.yaml) | producer | **explicit switch**: `fallback` output, primary tier wrapped in `retry`, falls over to the shadow and retries through the promote |

Both match the recommended pattern documented in
[`../../docs/client-contract.md`](../../docs/client-contract.md) and measured in
[`../../docs/findings.md`](../../docs/findings.md) (RPCN is the fastest engine in
the matrix, producer RTO ~4.6s, 0 loss).

## Run locally

```bash
export PRIMARY_SEED=... SHADOW_SEED=... TOPIC=dr-test SASL_USER=... SASL_PASSWORD=...
rpk connect run consumer-dualread.yaml   # or: producer.yaml
```

`${VAR}` / `${VAR:default}` placeholders are resolved by Connect from the
environment at start-up.

## How it is deployed / tested here

These two files are the **canonical source**. The Kubernetes Deployments in
[`../../k8s/clients/`](../../k8s/clients/) (`rpcn-dualread.yaml`,
`rpcn-producer.yaml`) are Deployment-only; the scenario scripts create the
ConfigMap from the files here, e.g.:

```bash
kubectl -n clients create configmap rpcn-dualread-pipelines \
  --from-file=consumer-dualread.yaml=clients/rpcn/consumer-dualread.yaml \
  --dry-run=client -o yaml | kubectl apply -f -
```

So there is a single copy of each pipeline (here), mounted into the stock Connect
image at deploy time -- the same `--from-file` ConfigMap pattern the Python and
Node clients use for their source.

## Why distinct groups + seq dedup (the two easy-to-get-wrong details)

- **Distinct consumer group per cluster** (`-primary` / `-secondary`): the shadow
  link replicates ALL consumer-group offsets, so a shared group lets the primary
  reader's offset clobber the secondary reader and skip records after a promote
  (measured: 850-record silent loss).
- **Dedup by `seq`, not `(partition, offset)`**: the switch producer rewinds and
  re-produces boundary records at new offsets on the other cluster, so
  offset-based dedup would pass a duplicate through.

See [`../../docs/client-contract.md`](../../docs/client-contract.md) for the full
rationale and [`../../docs/scenarios.md`](../../docs/scenarios.md) S10 for the
distinct-vs-shared evidence.
