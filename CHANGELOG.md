# Changelog

## Unreleased

### Production readiness
- Refuse to start on unknown or contradictory settings, and in production on unsafe keys.
- Optional API key for clients (`RTML_API_KEY`), required in production. CORS is off by default.
- Reject infinite, oversized and far-future values. Limit chunked request bodies too.
- Kafka: fix committing and lag with the real client, group commits, add login settings, and send
  records that cannot be processed to the dead letter topic instead of stopping.
- Restart a failed stream automatically. Add `/health/live` and `/health/ready`.
- Save state on shutdown. A restart now keeps the fitted model and gives identical scores.
- Forget idle entities. They used to stay in memory forever.
- Start burn-in again after a long gap in traffic.
- Failing disks no longer stop scoring. The alert file is rotated.
- Every log line is valid JSON.
- Image without root, with pinned and hashed packages. Add `docker-compose.prod.yml`, Prometheus
  alert rules, an image smoke test and a vulnerability check in CI.
- Update FastAPI and Uvicorn, and remove orjson, which has known vulnerabilities without a fix.

### Behaviour changes
- `time_since_last` was always 0. It now measures the gap to the previous event.
- Amount statistics are exact. Rounding errors used to leak into the scores.
- Old snapshots are not used: the first start after this update is a clean one.
- Scripts that replay `dev_stream.jsonl` now use `configs/replay.yaml`. The benchmark threshold was
  recalibrated from 0.9965 to 0.9967, because both fixes above change scores.
- The numbers in `docs/benchmark_report.md`, `docs/soak_report.md` and `artifacts/live_run*` were
  measured before this update.

### Drift detection
- Add drift checks on raw event fields: amount distribution, extreme amounts and category mix.
- Report which checks raised drift in `drift_reasons` and the `drift_check_triggered` metric.
- Burn-in now defaults to `window_seconds` in every config except `benchmark.yaml`.
- Lower the `adaptation` limits in `base.yaml`. Scores never reached the old ones after burn-in,
  so no anomaly alert could fire.
- Fix `ks_stat_threshold` for data with repeated values.

## 0.1.0
- Initial production-style streaming ML skeleton:
  - Streaming sources (synthetic + JSONL replay)
  - Windowed features (per-entity)
  - Unsupervised anomaly scoring (Isolation Forest + normalization)
  - Drift detection (KS, PSI, ADWIN)
  - Guarded threshold adaptation
  - FastAPI service + Prometheus metrics + structured JSON logs
  - Deterministic replay and evaluation harness
