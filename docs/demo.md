# Demo

## Grafana dashboard

```bash
docker compose up --build
```

Open http://localhost:3000. The dashboard loads without a login.

| Time after start | What you should see |
| --- | --- |
| 0:00 to 1:35 | Warm-up: windows fill, then the model and drift reference are fitted |
| 1:35 to 3:20 | Stable traffic, status `STABLE` |
| about 3:20 | Transaction amounts double |
| about 4:00 | Drift score crosses the limit and the status turns to `DRIFT` |

Prometheus is at http://localhost:9090. To run another config: `RTML_CONFIG=configs/dev.yaml docker compose up`.
Kafka is optional: `docker compose --profile kafka up`.

## Detection results by drift type

```bash
PYTHONPATH=. python scripts/evaluate_drift_scenarios.py --config configs/demo.yaml --seeds 5
```

Results are saved to `artifacts/drift_scenarios.json`.

## Manual steps

1. Generate stream:
```bash
python scripts/generate_stream.py --config configs/dev.yaml --out data/raw/streams/dev_stream.jsonl
```

2. Run API:
```bash
python scripts/run_api.py --config configs/dev.yaml
```

3. Watch metrics:
- Open `/metrics` and look at:
  - `current_threshold`
  - `drift_active`
  - `anomaly_rate_recent`
  - `alerts_emitted_total`

4. Fetch alerts:
- `GET /alerts?limit=50`
