---
sidebar_label: Worker mode
title: "Worker mode: run the proxy next to your app"
description: Run QueryFlux workers next to your applications. They get config, limits and query history from a control plane and never connect to its Postgres database.
image: img/queryflux-hero-banner.png
---

# Worker mode

This page is about running worker mode. For how it works and why, see the [Worker mode design](../architecture/worker-mode).

In worker mode, one QueryFlux deployment owns the config and the others run queries with it:

- The **control plane** owns the config in Postgres. It serves Studio and the admin API, and can run queries itself.
- **Workers** run close to the applications that query them: as a sidecar in each application pod, or as a small service per team or site. A worker holds no config of its own and never connects to Postgres. Instead it:
  - pulls its config from the control plane;
  - shares capacity limits through the control plane;
  - sends its query history to the control plane.

<img
  src="/img/docs/worker-mode-topology.svg"
  alt="Worker mode topology: applications talk to workers; workers talk to query engines and to the control plane for config, capacity, and history; only the control plane connects to Postgres"
/>

Running QueryFlux without workers works exactly as before. Worker mode is opt-in, through `queryflux.role`.

## When to use it

| Setup | Use |
|-------|-----|
| One QueryFlux deployment, every client reaches it | `role: standalone` (the default). See [Multi-replica operations](./multi-replica) for HA. |
| QueryFlux next to each application, or in networks that cannot reach the database | `role: controlPlane` plus workers |
| Many small QueryFlux deployments that should share one config, one set of limits and one query history | `role: controlPlane` plus workers |
| Workers in a remote network (another data center, a customer site) that may only connect outbound | Workers behind one [hub](./hub) per site |

## Roles

| `queryflux.role` | Owns config | Connects to Postgres | Admin API and Studio | Serves workers |
|------------------|-------------|----------------------|----------------------|----------------|
| `standalone` (default) | Yes (YAML or Postgres) | Optional | Yes | No |
| `controlPlane` | Yes | Yes, for shared capacity | Yes | Yes |
| `worker` | No, pulled from the control plane | **Never** | No: ops listener only | No |
| `hub` | No, relayed from the control plane | **Never** | No: worker API and ops endpoints only | Yes, the workers at its site. See [Hub](./hub). |

Keys under `queryflux` apply to every role, except that each role other than `standalone` has its own section: `queryflux.controlPlane`, `queryflux.worker` or `queryflux.hub`. A section set on another role is rejected. Every key, its default and its rules: [Configuration by role](../role-configuration).

A control plane without Postgres serves the config it started with, and its workers coordinate with `worker.coordination.mode: local`.

## Configuration

### Control plane

```yaml
queryflux:
  role: controlPlane
  workerSecret: <long-random-secret>
  persistence:
    type: postgres
    url: postgres://queryflux:<password>@postgres:5432/queryflux
  adminApi:
    port: 9000
  controlPlane:
    history:
      endpoint: null          # optional: workers send history here instead of to the control plane
      redaction: full         # full | maskLiterals | metadata
```

The worker API lives on the admin port, under `/worker/*`. It uses its own bearer secret and does not accept the admin API's credentials. Hubs instead enroll with a key of their own ([Enrolling a hub](./hub#enrolling-a-hub)); with Postgres and no `workerSecret`, only enrolled hubs are accepted.

### Worker

```yaml
queryflux:
  role: worker
  workerSecret: <long-random-secret>
  worker:
    name: checkout-7f9c      # optional; defaults to the hostname (the pod name)
    labels: { team: checkout }
    labelsFile: /etc/podinfo/labels   # optional: the pod's own labels (downward API), merged over labels
    upstream:
      url: https://queryflux-control:9000
      pollTimeoutSecs: 30          # long-poll hold time
      heartbeatIntervalSecs: 10
      allowInsecureHttp: false     # local demos only: snapshots carry credentials
      peerBootstrap:               # optional: start from a running worker's config
        address: queryflux-workers-headless:9000
        afterSecs: 10
        maxAgeSecs: 86400
    coordination:
      mode: controlPlane           # controlPlane | local
      onUnavailable: failClosed    # failClosed | localLimits
    history:
      endpoint: null               # optional override of the snapshot's endpoint
      spoolMaxRecords: 50000
  frontends:
    trinoHttp: { enabled: true, port: 8080 }
  adminApi:
    port: 9000                   # ops listener: /health, /readyz, /metrics, /worker/status
```

Everything the control plane owns is rejected in a worker config: `persistence` (other than `inMemory`), clusters, groups, routers, `routingFallback`, `auth`, `authorization`, `catalogProvider`, `guardrails`, `accessControl`, `translation.mode`, `translation.errorOnUnsupported` and `capacity`. Other `translation` settings (`pythonScripts`, `schemaResolutionTimeoutMs`) stay local to the worker for now. `queryflux validate` lists any such settings it finds.

QueryFlux does not expand environment variables in its config file. Mount a worker config that holds the shared secret from a Kubernetes Secret.

## How config reaches workers

1. **Snapshot.** The control plane serves `GET /worker/config`. The response is everything a worker needs to compile its live config: clusters, groups, routers, translation scripts, settings, the history policy and the translation failure policy (`translation.mode` and `errorOnUnsupported`, applied without a restart). Its `revision` is a content hash, so the same config has the same revision on every control plane replica.
2. **Change detection.** The worker long-polls `GET /worker/config/wait?since=<revision>`. The control plane answers as soon as its config changes, usually in under a second. Otherwise it answers after `pollTimeoutSecs` with `304 Not Modified`.
3. **Activation.** A new snapshot is verified (schema version, revision hash) and compiled strictly: an invalid adapter or script rejects the whole snapshot. Only then is it swapped in atomically. A rejected snapshot leaves the previous one active, and the worker reports the error in its heartbeat and in `/worker/status`.
4. **Before the first snapshot.** The worker accepts connections, but queries get a retryable "not configured" error:

   | Protocol | Error |
   |----------|-------|
   | Trino HTTP | `503` with `Retry-After` |
   | Postgres wire | `57P03` |
   | MySQL wire | `1053` |
   | Flight SQL | `UNAVAILABLE` |

   `/readyz` returns `503` until the first snapshot is active. Use it as the startup probe.

While the control plane is unreachable, a worker keeps serving the last config it activated, and retries with backoff (with jitter, up to 60 seconds).

### Starting while the control plane is down

Any config a worker starts with while the control plane is down may be missing recent edits. Two mechanisms keep it as recent as possible, and make its age visible:

- **The control plane serves its last good config.** If building the config from Postgres fails or takes longer than 10 seconds, the control plane serves the last config it built. Run 2+ control-plane replicas, and a Postgres outage does not stop workers from starting.
- **Peer bootstrap** (`worker.upstream.peerBootstrap`, off unless set). A worker that has no config, and still cannot sync from the control plane after `afterSecs`, copies the active config from a running worker:
  - **Where it looks:** `address` is resolved and each address is tried in turn. Use a headless Service (Helm: `service.headless.enabled`), which resolves to every ready worker, so one attempt can try them all. The plain worker Service also works, reaching one ready worker per attempt. Either way only ready workers are listed, and they all have a config.
  - **Authentication:** peers serve `/worker/peer-config` on their ops port, behind the fleet's shared secret.
  - **Age limit:** a copy whose config the control plane last confirmed more than `maxAgeSecs` ago is refused.
  - **What it does not cover:** a full fleet restart during an outage, because no peer has a config to share.

A worker running a copied config reports it:
- `/worker/status` shows `configSource: peer`, `stale: true` and `confirmedAt`, the last time the control plane confirmed that config.
- `queryflux_worker_config_stale` is `1`.

The worker checks the copy with the control plane as soon as the control plane answers. A changed config is fetched and activated, and an unchanged one is confirmed. Either way the stale flag clears. Peer traffic carries the full config, credentials included, so keep the ops port inside the cluster: use a NetworkPolicy, and mTLS from a service mesh.

Each worker registers on start and heartbeats every `heartbeatIntervalSecs`. The control plane's `worker_registry` table holds each worker's name, labels, version, active revision, last error and last-seen time.

## Shared capacity

With `worker.coordination.mode: controlPlane`, the following go through the control plane's `/worker/capacity/*` and `/worker/sweep-lock/*` endpoints:

- the worker's capacity leases;
- engine reconcile locks;
- published engine running counts.

One `maxRunningQueries` therefore holds across the control plane and every worker. This requires the control plane to run with Postgres (distributed mode).

| Situation | Behavior |
|-----------|----------|
| Control plane reachable | Leases are taken and released per query. Leases of a worker that dies expire through the control plane's stale-lease sweep. |
| Control plane down, `onUnavailable: failClosed` (default) | New queries wait in the queue until the capacity wait timeout. Running queries finish. |
| Control plane down, `onUnavailable: localLimits` | New queries are admitted against the worker's own limit. The fleet can exceed the global limit until the control plane returns. |
| `mode: local` | Limits apply to each worker alone. Use this only when one worker serves a group. |

**Fairness.** The shared limit is a hard cap, but queries waiting on different workers are not served in one global order: each worker retries for its own waiting queries. To check whether some workers wait more than others for the same group, compare per worker (per scraped pod):

```promql
# 95th percentile time spent waiting for capacity, per worker
histogram_quantile(0.95, sum by (pod, cluster_group, le) (rate(queryflux_queue_duration_seconds_bucket[10m])))

# how often each worker had local room but the shared limit was full
sum by (pod, cluster_group) (rate(queryflux_capacity_lease_denied_total[10m]))
```

A consistently higher wait on some workers for the same group means waiters are being starved. An ordered wait queue on the control plane is planned for that case.

Each worker sweeps its own zombie and stale queued queries. Those live in its memory.

If two or more workers share clusters with `worker.coordination.mode: local`, the control plane logs a warning, because the effective limit is then multiplied by the number of workers.

## Query history

Workers keep no durable history. Each finished query's record goes upstream:

<img
  src="/img/docs/worker-mode-history-uplink.svg"
  alt="Query history uplink: worker posts records to the control plane by default, or to an optional named history endpoint"
/>

- **Delivery.** Records are batched (up to 200 per request), queued in a bounded spool (`spoolMaxRecords`) and retried with backoff. When the spool is full, the oldest records are dropped and counted. The query path never waits on the network. A final flush runs after the shutdown drain.
- **Idempotent ingest.** A retried batch is safe: the control plane keeps the first record per proxy query id, and counts it once in digest stats.
- **Throughput.** The control plane stores each batch with one insert and one digest-stats upsert, so Postgres sees two statements per batch, not two per query. It writes up to 2 batches at once, using connections from the admin pool (`queryflux.persistence.adminPoolSize`). When ingest falls behind, it answers `503` with `Retry-After`, and workers keep the batch spooled and retry. Watch `historyUplink.queued` and `lastError` on workers: a queue that keeps growing means the control plane's Postgres cannot keep up.
- **Attribution.** Every record is stored with the worker's name (`query_records.worker`, shown in query history). Labels are in `worker_registry`.
- **Redaction**, applied on the worker before a record leaves it:

  | `redaction` | Kept |
  |-------------|------|
  | `full` | Everything |
  | `maskLiterals` | SQL replaced by its parameterized digest. String and number literals masked in other SQL and in error messages. |
  | `metadata` | Fingerprints, timings, status, engine stats. No SQL, error text or routing trace. |

- **Secret handling.** The worker sends the control plane's shared secret only to the control plane, never to a separate history endpoint.

Cluster snapshots are not sent upstream. With shared capacity, the control plane's own snapshots already count every worker's running queries.

## One control plane for many tenants

A provider hosting control planes for many customers can run them in one process.
Every tenant is a complete control plane with its own Postgres schema
([`persistence.schema`](../configuration.md)), so tenants share nothing but the database
and the process.

```yaml
queryflux:
  role: controlPlane
  adminApi: { port: 8080 }        # public: hubs and workers
  persistence:
    type: postgres
    url: postgres://qf:secret@db:5432/queryflux
    poolSize: 4                   # per tenant
  controlPlane:
    tenancy:
      hostSuffix: .cp.example.com # acme.cp.example.com → tenant acme
      platformPort: 9100          # internal: tenant lifecycle and admin APIs
```

Set `QUERYFLUX_PLATFORM_TOKEN` (at least 16 characters). Every request to the platform
listener must carry it as `Authorization: Bearer <token>`.

**Adding and removing tenants** is done on the platform listener:

| Call | Effect |
|---|---|
| `PUT /platform/tenants/{id}` | Registers the tenant and starts it, after creating and migrating its schema. The body `{"schema": "..."}` is optional; the default is `tenant_<id>`. Returns `201`, `200` if it was already registered, or `409` if the id or schema belongs to another tenant. |
| `GET /platform/tenants[/{id}]` | Shows each tenant's schema, host, whether it is running, and any startup error. |
| `DELETE /platform/tenants/{id}` | Stops the tenant and unregisters it. Its schema and data are kept; drop them yourself. |

A tenant id is a lowercase DNS label, because it is the first label of the tenant's host.
Each replica starts the tenants that are registered and follows changes within 10
seconds.

**Serving tenants.**
- The public port serves only `/worker/*`, for the tenant named by the host. Hubs and
  workers authenticate against that tenant's enrolled hubs, so one tenant's hub is
  refused by every other tenant.
- The platform port serves every tenant's admin API, `/metrics` and worker API. Choose the
  tenant with `X-QueryFlux-Tenant: <id>`. These callers act as the
  [platform](../authentication.md#admin-api-access): `X-QueryFlux-Scopes` narrows what a
  request may do, and `X-QueryFlux-Actor` records whom it acts for in the tenant's audit
  log.
- A tenant starts with no clusters; add them through its admin API.
- A control plane with no query listener does not connect to engines, because they run at the customer's site. On such a control plane, "Test connection" (`POST /admin/config/clusters/test`) says so instead of failing to connect. A control plane with a query listener connects to the engine and runs the test. Each worker reports health for clusters that are members of enabled groups (the same set it probes) in its heartbeat, as `status.clusters` in `GET /admin/workers`, and workers behind a hub report through the hub. A cluster appears there only after a probe of its current config has completed, so it is omitted at first and again after its config changes. Workers with no query frontend do not probe, so their `status.clusters` stays empty.

## Operating workers

**Ops listener** (the worker's `adminApi.port`):

| Path | Purpose |
|------|---------|
| `/health` | Liveness |
| `/readyz` | `200` once a config snapshot is active |
| `/metrics` | Prometheus metrics for this worker |
| `/worker/status` | Revisions (downloaded, active), config source and staleness, last sync, last error, history policy and delivery counters (`queued`, `sent`, `dropped`, `lastError`) |
| `/worker/peer-config` | With `peerBootstrap` set: the active config, for workers starting without the control plane (shared secret required) |

**Things to alert on:**

- `consecutiveFailures` growing in `/worker/status`, or `queryflux_config_reload_failures_total{stage="worker_activate"}`. The worker is serving a stale config.
- `queryflux_coordination_failures_total` on workers. With `failClosed`, new queries are waiting on the control plane.
- `queryflux_worker_config_stale` at `1` for long. The worker started from a peer's config and the control plane has not answered since.
- `historyUplink.dropped` above zero. The history endpoint was down longer than the spool lasted.

**Upgrades.** The snapshot and history formats are versioned (`schemaVersion`). Upgrade the control plane first. A worker rejects a snapshot version it does not understand and keeps its active config.

**Database migrations.** Upgrading to worker mode runs migrations V18–V20 at startup (with `persistence.autoMigrate`, the default):
- **V18 and V20** add the worker registry and its status column. They're quick.
- **V19** adds `query_records.worker` and builds an index on it. On a large `query_records` table, inserts into query history wait until that index is built.

To avoid a pause in history writes, run `queryflux migrate` in a maintenance window before upgrading, or create the index yourself first with `CREATE INDEX CONCURRENTLY IF NOT EXISTS query_records_worker ON query_records (worker, created_at DESC) WHERE worker IS NOT NULL`. The migration then finds it already there.

The migrations are forward-only: once they've run, an older QueryFlux won't start against that database. Back it up before upgrading.

## Deploying

- **Docker Compose:** [`examples/worker-mode`](https://github.com/lakeops-org/queryflux/tree/main/examples/worker-mode) runs a control plane, Postgres, Studio and two workers.
- **Helm, shared-service workers:** `charts/queryflux/examples/control-plane-values.yaml` and `worker-values.yaml`, one release each. Add `worker-autoscaling-values.yaml` to scale workers on load. Adding workers never raises a limit: with shared capacity, `maxRunningQueries` holds across the fleet.
- **Native sidecar** (Kubernetes 1.29+): one worker inside each application pod. Step by step: [Add a worker as a sidecar](./worker-sidecar). The example manifest is `charts/queryflux/examples/worker-sidecar-manifest.yaml`.
- **One worker per node:** `charts/queryflux/examples/worker-daemonset-values.yaml` runs workers as a DaemonSet. With `service.internalTrafficPolicy: Local`, apps keep one Service address, and each connection goes to the worker on the app's own node. There's no fallback while a node's worker restarts, so rollouts replace one node's worker at a time.
- **A control plane that runs no queries** (one per tenant, serving remote sites): `charts/queryflux/examples/hosted-cell-values.yaml` and `hosted-cell-config.yaml`. With no query frontend enabled, it doesn't health-check engines, which may be unreachable from where it runs. Its ingress exposes only `/worker`. Pin each instance to its own schema with [`persistence.schema`](../configuration.md) so several can share one Postgres database (locks and LISTEN/NOTIFY channels are schema-scoped). Or give each instance its own database. Put the database URL and worker secret in a Secret and override them with `QUERYFLUX_PERSISTENCE_URL` / `QUERYFLUX_WORKER_SECRET` (see the example's `env`).
- **A site's hub and workers** (customer cluster, outbound to a hosted control plane): `charts/queryflux/examples/site-hub-values.yaml` and `site-workers-values.yaml`. One Secret holds the enrollment token and worker secret; the chart renders the rest of the config.

See the [Helm chart README](https://github.com/lakeops-org/queryflux/blob/main/charts/queryflux/README.md#worker-mode).

## Version skew

The control plane, hubs and workers don't need to run the same release. They work together as long as they share the snapshot schema version (`schemaVersion`, 1 today) and the query-history batch version (1 today). Upgrade them in any order: a hosted control plane, for example, is upgraded first, and each site upgrades its hub and workers on its own schedule.

- A newer control plane can add top-level snapshot fields. Older hubs, snapshot caches and peers pass them on unchanged. Older workers ignore them and still verify the revision.
- A newer worker or hub reads a snapshot from an older control plane: fields it knows but doesn't receive keep their defaults.
- Query-history batches and worker reports work the same way: unknown fields are ignored, missing ones default.
- A schema version bump is a breaking change and is called out in the release notes. A worker that receives a version it doesn't support reports `unsupported_snapshot_version` and keeps its active config.

For contributors, two tests in `crates/queryflux-core/src/worker_snapshot.rs` enforce this:
- **Older control plane:** a v1 snapshot from an older control plane (a fixed fixture) must still verify. A new field therefore needs `#[serde(default, skip_serializing_if = ...)]`.
- **Newer control plane:** a snapshot with a field this version doesn't know must verify and pass through unchanged.

Only top-level fields pass through. Data added inside a group, router or other typed value needs a version bump.

## Security notes

- Snapshots embed cluster credentials. Serve the control plane's admin port over TLS. `allowInsecureHttp` exists for local demos.
- All workers share one secret. A worker that holds it can read the full config, so run workers only in environments you trust with those credentials.
- Workers never hold database credentials for QueryFlux's own Postgres.

## Limitations

- A running query lives in the memory of the worker that started it. That covers Trino result polls (`nextUri` points at the address the client used) and Snowflake and MCP sessions.
  - For a shared-service worker with more than one replica, set `service.sessionAffinity: ClientIP` in the Helm values (`worker-values.yaml` does), and use sticky sessions on any external load balancer.
  - Sidecar workers are not affected.
  - Forwarding a request to the worker that owns the query, so that any load balancer works, is planned.
- Per-worker credentials and secret references in snapshots are planned. For workers in a remote network, see [Hub](./hub).
