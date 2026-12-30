# Runbook

## Prometheus alerts

Rules are in `monitoring/alerts.yml`. To be notified, connect an Alertmanager.

| Alert | First steps |
| --- | --- |
| `ServiceDown` | `docker compose ps`, then the logs. "Refusing to start" and "Invalid configuration" list every problem. |
| `StreamDown` | Find `stream_failed` in the logs. The stream retries by itself, waiting 1 to 60 seconds. Usually the broker is unreachable or the credentials are wrong. |
| `InternalErrors` | `component` says where: `snapshot`, `alert_sink` and `feedback` mean disk trouble, `kafka_commit` a rebalance, `stream` a failed event. |
| `SnapshotStale` | Check space and permissions on the state volume. Do not restart before it is fixed: up to that point only memory has the state. |
| `EventsDropped` | See "Overload / Data Loss". |
| `EventsDeadLettered` | Read the dead letter topic. The `reason` header says why and `source` gives the original topic, partition and offset. |
| `ProcessingLagHigh`, `ConsumerLagHigh` | Events arrive faster than they are processed. Check CPU and that `streaming.micro_batch.enabled` is true. |
| `DriftDetected` | `drift_reasons` in `/state` names the checks. If the change is expected and permanent, call `POST /admin/refresh_reference`. |
| `SmallDriftDetected` | Not urgent. `small_drift_reasons` in `/state` names the checks. Often it is slow, natural change. If it is expected, call `POST /admin/refresh_reference`. |
| `AnomalyRateHigh` | Check `/alerts` for a common cause. During drift the threshold is frozen on purpose. |

If an event fails during processing, its whole micro-batch goes to the dead letter topic. Those
event ids are remembered, so sending them again unchanged returns `duplicate`.

## Overload / Data Loss

- Default policy is `streaming.ingestion.overload_policy=backpressure`.
- If `dropped_events_total > 0` in backpressure mode, treat it as a correctness incident.
- If `overload_policy=drop`, any non-zero `drop_rate` is a critical condition by design.
- Primary signals:
  - `queue_depth`
  - `processing_lag_seconds`
  - `max_processing_lag_seconds`
  - `dropped_events_total`
  - `drop_rate`

## Restart Recovery

- If a snapshot cannot be used, the service starts clean, logs `state_restore_failed` and keeps the file as `snapshot.json.rejected`.
- Verify `/health` and `/state` after restart:
  - `restored_state`
  - `last_snapshot_time`
  - `threshold`
  - `drift_active`
  - `dropped_events_total`
- Snapshot includes recent dedupe state. Replayed `event_id` values after restart should return `duplicate`, not mutate state twice.

## Feedback

- `GET /feedback/quality` shows precision and recall per model version. If precision falls, look at
  recent alerts. If recall falls, there may be a new kind of fraud: report it and train again.
- `503 feedback_store_unavailable`: the file `snapshot.feedback.db` on the state volume cannot be read
  or written. Scoring goes on, but events are not remembered. Check space and permissions. If the
  file is damaged, stop the service, move the file away and start again. Reports in it are then lost,
  unless you send them again for events that are remembered.
- To back it up while the service runs: `sqlite3 snapshot.feedback.db ".backup copy.db"`.

## Admin Controls

- Endpoints:
  - `POST /admin/freeze_adaptation`
  - `POST /admin/unfreeze_adaptation`
  - `POST /admin/refresh_reference`
  - `GET /admin/model`, `POST /admin/model/train`, `/promote` and `/discard`, see [Replacing the model](drift_strategy.md#replacing-the-model)
  - `POST /feedback` and `GET /feedback/quality`, see [Fraud model and feedback](fraud_model.md)
- Protection:
  - `x-api-key` must match `RTML_ADMIN_API_KEY`, or `security.admin_api_key` if that is not set
  - send `x-admin-actor`
  - send `reason` query param
- Audit expectations:
  - every admin action logs `audit_type=admin`
  - every threshold movement logs `audit_type=threshold_change`

## Required operator actions

- If lag rises and adaptation is frozen by circuit breaker:
  - reduce the input rate or give the process a faster CPU (see docs/deployment.md on scaling)
  - keep adaptation frozen until lag normalizes
  - review whether replay timestamps are stale before using lag metrics operationally
- If drops occur in `drop` mode:
  - page on-call
  - capture the audit log entry `overload_drop`
  - switch back to `backpressure` unless loss is an explicit business decision
- If soak test fails on drops in default mode:
  - do not treat the build as production-safe
  - investigate queue sizing, scorer latency, and downstream sink latency
- If duplicate traffic increases:
  - inspect `duplicate_events_total`
  - verify upstream delivery semantics before relaxing dedupe cache sizing
- If restore is unexpectedly false after a restart:
  - inspect snapshot path permissions and schema version
  - do not assume continuity of threshold or dedupe state until restore is confirmed
