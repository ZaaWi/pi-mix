# pi-mix

A two-node home-lab sensor pipeline. The Pi reads Arduino DHT11/LDR over UART at 9600 baud, receives IR and BLE events, and serves live MQTT/SSE data. The Vaio stores history on its HDD.

| Node | Services | Storage |
| --- | --- | --- |
| Pi (`the-bear`) | UART bridge, DHT11/LDR/IR/BLE agents, MQTT, API, dashboard | Live state and bounded queues in RAM; no sensor history volumes |
| Vaio (`vaio-server`) | PostgreSQL, Redis, db-ingestor | Local-path PVCs on HDD |

PostgreSQL is shared infrastructure, independent of this sensor application. Sensors use the dedicated `pi_mix` database and restricted `pi_mix_writer` role. Other projects should have their own databases and roles. Redis is an expendable shared cache: each project gets an ACL user and key prefix. The API caches successful history queries for 20 seconds under `pi-mix:history:*`; cache failure falls back to VictoriaMetrics.

VictoriaMetrics retains detailed sensor history for one year. PostgreSQL keeps 15-minute and hourly aggregates. The writer checkpoints immutable batches to the Vaio every 10 seconds and writes PostgreSQL every minute. MQTT acknowledgements follow checkpoint fsync; transactional event and batch identities prevent duplicate replay. Hourly averages are weighted by sample count, and late arrivals update closed buckets.

## Availability limits

Live collection remains usable while the Vaio is offline. Pi publishers and MQTT use bounded RAM queues, intentionally without SD persistence. A Pi/broker restart loses data that has not reached the Vaio; a sufficiently long storage outage fills queues and causes gaps. This architecture does not promise lossless history during those failures. Persistent Vaio batches survive writer/database restarts. Events older than seven days are rejected; event deduplication records are retained for nine days, while batch replay identities remain permanent.

The dashboard distinguishes stale sensor values from an open SSE connection and reports history-storage failures. IR and scale are event-driven, so lack of a recent event does not itself mean hardware failure.

### Incident history

**2026-11-05 22:23 → 2026-11-06 09:44 UTC — telemetry gap.** The ingestor stalled with MQTT connected but no messages delivered. Because the broker has `persistence false` and the Pi agents keep only bounded in-memory queues, everything published during the gap is unrecoverable. The 22:00 hour has partial 15m buckets and a partial 1h aggregate; the 23:00–08:00 hours are absent from both Redis and PostgreSQL. The 09:00 hour rolls up only the 09:30 and 09:45 buckets (ingestion resumed at 09:44), so its 1h count is lower than a normal hour.

Root cause: the ingestor used a persistent MQTT session (`SetCleanSession(false)`). After a rollout, the broker could replay an unacked QoS1 message before `OnConnect` had registered the subscriptions. That replay was never acked, so the broker stopped delivering on every topic while `/readyz` still reported healthy. The fix is `SetCleanSession(true)`: a resumed session's in-memory backlog is no longer replayed, trading a short-outage loss for a session that cannot wedge. The ack watchdog still bounds a single message that fails to merge while Redis is down. Verified by restarting only the ingestor and observing ingestion resume without restarting Mosquitto.

## Repository and deployment

- `agents/`, `web/`, `firmware/`: application source.
- `k8s/`: sensor application manifests and encrypted credentials.
- `infrastructure/database/` is deprecated. The live Argo CD `database` Application still syncs this path from `feat/db-ingestor`. Keep it until Stage 4 publishes `pi-cluster` and switches the Application source.
- `agents/ingestor/migrations/`: explicitly applied database schema and upgrades. Runtime writers do not have DDL privileges.
- `ops/`: recovery, credential provisioning and manual firmware job. Firmware is flashed explicitly, never as an automatic sync hook.

GitHub Actions tests all Go services, Python publishers and the typed dashboard build before publishing images. Vaio workloads have amd64 and arm64 images. One manifest commit updates all images together only after every build succeeds. Hardware services use Recreate to avoid simultaneous UART/GPIO/MQTT ownership.

Credentials are cluster-scoped SealedSecrets. To provision or reseal, run `ops/provision-credentials.py --cert <public-cert.pem> --kubeseal <binary>` locally. It reuses existing secrets and writes only encrypted manifests to Git. Configure the PostgreSQL role/schema before switching the writer. Do not apply the Vaio history manifests over an existing Pi installation until its data has been copied to the new PVCs.

Shared database access is allowed from `database`, `iot`, and namespaces labeled `homelab/database-access=true`; authentication still applies. MQTT permits only authenticated traffic: `pi/#` (read/write) and `cudy/#` (read for the ingestor, write-only for the router collector). UART mutation RPCs require `bridge-control`; read RPCs are restricted by a NetworkPolicy to sensor agents and the manual flasher.

## Cudy router telemetry

The Cudy LT18 4G router is read-only scraped by the `cudy-collector` (separate repo), which publishes one scalar series per message on `cudy/telemetry/<metric>` with payload `{ts, value, unit}`. The ingestor subscribes `cudy/telemetry/+` and stores each series as `sensor_cudy_<metric>` in the same Redis/PG rolling layout (raw, 15m, 1h), deduplicated deterministically per `(metric, ts)`. History queries work via the normal API, e.g. `{__name__="sensor_cudy_rsrp"}`.

- Series follow the collector's contract: `rssi, rsrp, rsrq, sinr, band, ul_bandwidth, dl_bandwidth, connected`, traffic counters per interface and `clients_count`.
- The broker ACL grants `cudy` a write-only `cudy/#` (collector) and `pi-mix` read access to `cudy/#` (ingestor). The `cudy` MQTT user's password lives in the `mosquitto-auth` SealedSecret — reseal it after adding the user.
- Counters (byte/packet totals) are stored and rolled up as-is; the `last`/`last_ts` aggregation fields carry the latest counter value. Rate conversion is a dashboard-side concern.
- The dashboard consumes the retained `cudy/state/*` snapshots plus `/api/cudy/{events,usage,config,clients/history}` for timelines, quota and per-client history.

### Billing cycle ownership

Apply `agents/ingestor/migrations/004_cudy_cycles.sql` as the database administrator before rolling out the new ingestor. PostgreSQL owns active and historical cycles and stores caps as decimal GB with exact byte precision. On its first start, the ingestor imports the existing LabOps ledger from `pi-mix:cudy:cycles` when present. Verify that the legacy mirror contains the cycles to transfer before rollout. The ingestor restores its Redis snapshots from PostgreSQL at startup and during maintenance. The API reads `pi-mix:cudy:cycles:canonical` so a legacy LabOps publish cannot undo a pi-mix change. Stage 4 retires the LabOps publisher.

The dashboard starts and edits cycles through `POST /api/cudy/cycles` and `PUT /api/cudy/cycles/{id}`. Requests express allowances in bytes and timestamps as Unix seconds. Renewal closes the active cycle at the new cycle's start. For an active cycle, legacy `PUT /api/cudy/config` updates the allowance in GiB and the projected reset day. A zero cap leaves the active cycle's required allowance in place. Legacy config continues to accept zero to clear the cap override when there is no active cycle.

LabOps can read `GET /api/internal/rollup-health` from the in-cluster API Service. It returns the age of the oldest dirty hour, the count of series with dirty hours, and the timestamp and value of each stream's latest raw sample. A sample is stale after 15 minutes or when absent. For event-driven streams, this indicates sample age. The dashboard ingress does not route the internal endpoint.

The tracked secret examples are under `ops/secret-examples/`, outside the recursive Argo CD manifest path. Stage 4 moves the encrypted copies to `homelab-secrets` after its Argo CD source is ready.

## Verification and backups

Run `go test ./...` in each Go agent directory, `python3 -m unittest discover -s tests`, and `npm ci && npm run build` in `web`. Database replay/late-arrival integration tests additionally require `TEST_PG_DSN` pointing to a disposable database with the SQL migrations applied in order. Never use a production database for test setup.

The PostgreSQL CronJob writes a validated compressed cluster dump at 03:15 UTC
to a retained static volume on `the-bear`, while PostgreSQL itself runs on the
Vaio. It retains 14 days. Role passwords are excluded: retain encrypted
credentials and the SealedSecrets recovery key separately. The backup PV uses
`Retain`; deleting the claim does not delete its files. Periodically copy a
verified dump off-site as protection against loss of the whole lab.

The database PVC is dynamically provisioned, so protect its generated PV after
initial provisioning (and verify it during audits):

```bash
data_pv=$(kubectl -n database get pvc postgres-data -o jsonpath='{.spec.volumeName}')
kubectl patch pv "$data_pv" --type=merge \
  -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'
kubectl get pv "$data_pv" -o jsonpath='{.spec.persistentVolumeReclaimPolicy}{"\n"}'
```

For a post-deployment audit, check node and pod readiness, fresh `/api/state` timestamps and `/api/status`, successful history queries, writer `/status` pending batches, PostgreSQL aggregates, Redis cache hits and rejected anonymous access. Confirm PVC node affinity selects the Vaio and inspect failed backup jobs.

Operational references: [Mosquitto configuration](https://mosquitto.org/man/mosquitto-conf-5.html), [Redis ACLs](https://redis.io/docs/latest/operate/oss_and_stack/management/security/acl/), [VictoriaMetrics migration](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#data-migration).
