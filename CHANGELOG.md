# Changelog

## Unreleased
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
