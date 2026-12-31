# Contributing

This project is designed to mirror how production teams work:
- Small composable modules
- Config-driven behavior
- Strong typing and schemas
- Tests for correctness and regressions
- Observability first

## Dev workflow
```bash
make install
make test
make lint
```

## Speed tests
```bash
PYTHONPATH=. python scripts/load_test_api.py
PYTHONPATH=. python scripts/soak_test.py --smoke_mode --smoke_seconds 30
PYTHONPATH=. python scripts/benchmark.py --config configs/benchmark.yaml --duration_sec 120
```
The last two write a report to `docs/`. Commit it only if you want to publish the numbers.

## Guidelines
- No hard-coded thresholds/paths: use config.
- Keep streaming-safe logic (incremental updates, bounded state).
- Add tests for non-trivial logic (window eviction, drift triggers, guardrails).
- Prefer deterministic behavior for replay/debugging (seeded RNG, stable IDs).
