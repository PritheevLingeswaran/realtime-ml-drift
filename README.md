# Realtime ML Drift Detection System

Streaming-first machine learning system for real-time anomaly scoring, drift detection, guarded threshold adaptation, and production-style observability.

![Python](https://img.shields.io/badge/Python-3.11-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-API-009688)
![scikit-learn](https://img.shields.io/badge/scikit--learn-ML-F7931E)
![River](https://img.shields.io/badge/River-Online%20Drift-0A7E8C)
![Prometheus](https://img.shields.io/badge/Prometheus-Metrics-E6522C)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED)

## Problem

Many machine learning systems degrade after deployment because live data stops matching the training or reference distribution. In production, this creates two expensive failure modes:

- real anomalies are missed because the model becomes desensitized to new behavior
- false alerts increase because temporary shifts are mistaken for incidents

This project solves that problem by continuously scoring streaming events, monitoring feature and prediction drift, and adapting thresholds with safety guardrails instead of blindly retraining the model. The design is relevant to fraud detection, payments monitoring, platform reliability, abuse detection, and any high-volume event stream where model quality must be monitored in real time.

## Architecture

The system is built as an online inference pipeline with bounded state, deterministic replay, and operational controls for safe deployment.

- `Data ingestion`: synthetic stream, JSONL replay, or Kafka source
- `Embedding / feature pipeline`: per-entity windowed feature engineering with incremental aggregates
- `Retrieval / model layer`: anomaly scoring using `IsolationForest` with a `ZScore` online fallback, followed by score normalization
- `API layer`: FastAPI endpoints for scoring, alerts, health, state inspection, and metrics
- `Evaluation layer`: offline replay evaluation, live benchmarking, threshold sweeps, soak testing, and drift-quality reporting

Core flow:

1. Events enter through a bounded ingestion path with idempotency and backpressure controls.
2. Pydantic schemas validate input payloads.
3. The feature pipeline updates per-entity windows and computes streaming-safe features.
4. The scoring layer produces anomaly scores.
5. The drift monitor evaluates current windows against a stable reference using PSI, KS, and ADWIN-based signals.
6. A guarded threshold controller updates alert thresholds only when safety conditions allow it.
7. Alerts, Prometheus metrics, JSON logs, and snapshots are emitted for monitoring and recovery.

See [`docs/architecture.md`](docs/architecture.md) for the diagram and design choices.

## Model / Pipeline

The ML pipeline is designed for streaming operation rather than batch retraining.

- `Data preprocessing`
  - Validate incoming events with typed schemas.
  - Deduplicate events by `event_id` to support replay safety and at-least-once ingestion.
  - Maintain bounded queues and bounded per-entity state to avoid unbounded memory growth.
- `Feature engineering`
  - Build rolling entity-level features from recent transaction history.
  - Compute incremental aggregates from a window store instead of recomputing full histories.
  - Emit only config-enabled features for predictable runtime behavior.
- `Model training`
  - Train the primary anomaly scorer with `IsolationForest`.
  - Keep a `ZScore` baseline available as a deterministic, online-friendly fallback.
  - Never retrain automatically. `/admin/model` trains a second model that only scores along, compares
    the two, and switches when someone approves.
  - Learn from people: `POST /feedback` says which events were fraud, and
    `POST /admin/model/train?kind=fraud` trains gradient boosted trees on that. See
    [`docs/fraud_model.md`](docs/fraud_model.md).
- `Alert reasons`
  - Every alert says why, for example "amount 751.72 is 9 times this account's average of 85.51".
- `Inference pipeline`
  - Ingest event
  - Update entity window
  - Generate features
  - Score anomaly likelihood
  - Normalize scores
  - Evaluate drift on a periodic cadence
  - Apply guarded threshold adaptation
  - Emit alert and monitoring signals
- `Evaluation process`
  - Replay deterministic streams for reproducible experiments
  - Measure alert quality, latency, throughput, CPU, memory, and drift-detection behavior
  - Compare adaptive thresholding against fixed-threshold baselines

## Evaluation Metrics

The repository evaluates both model quality and production performance.

- `Precision`: how many emitted alerts are correct
- `Recall`: how many true drift events are detected
- `MRR`: not currently reported in this project because the system is anomaly/drift detection rather than ranked retrieval
- `Latency`: API and pipeline response time at p50, p95, and p99
- `Throughput`: sustained requests or events processed per second

All numbers below were measured on the current code.

## Results

**On data made by others.** One million simulated card payments with fraud labels. Settings were
chosen on the first nine months, results are for the following five:

| At 1.2 to 1.3% of payments flagged | This service | Flagging the largest amounts |
| --- | ---: | ---: |
| Precision | 24 to 25% | 22% |
| Recall | 55 to 58% | 51% |
| Defrauded cards reached | 207 to 211 of 228 | 222 of 228 |

Without labels, the service is only slightly better than a simple rule, and reaches fewer cards. That
changes once people report fraud and a model learns from it. Same months, about the same number of alerts:

| | Before feedback | [After learning from feedback](docs/fraud_model.md) |
| --- | ---: | ---: |
| Precision | 28% | 44% |
| Recall | 55% | 95% |
| Defrauded cards reached | 208 of 230 | 229 of 230 |

The data is simulated and its fraud looks the same all year, so expect less in real life. Comparing each hour
with the same hour in the past cut drift alarms from 187 to 5, all in the Christmas season.
[`docs/evaluation_public_data.md`](docs/evaluation_public_data.md) has the details, tests on real
payments and orders, and what this does not show.

**On our own synthetic drift**, 20 streams per type that were not used for choosing settings:

| Drift | Detected | Recall | Median delay | False alarms |
| --- | ---: | ---: | ---: | ---: |
| Amounts double | 20 of 20 | 0.94 | 500 events | 0 |
| 3% of amounts spike 12x | 20 of 20 | 0.85 | 900 events | 0 |
| New categories, 19% of traffic | 20 of 20 | 0.94 | 500 events | 0 |

Synthetic drift is easier to see than real drift. More in [`docs/demo.md`](docs/demo.md).

## Latency Benchmarks

Measured in a small cloud container (Intel Xeon 2.3 GHz, one core for the service). The clients of the
API test run on the same machine, so a real network adds to these times.

| What | Result | Command |
| --- | --- | --- |
| API, 1 client | p50 `0.7 ms`, p95 `1.2 ms`, p99 `1.5 ms`, `1280` requests/s | `scripts/load_test_api.py` |
| API, 3 clients | p50 `1.2 ms`, p95 `2.9 ms`, p99 `8 ms`, `1550` requests/s | `scripts/load_test_api.py` |
| Stream, one event at a time | `4700` events/s, no drops or crashes in 30 seconds | `scripts/soak_test.py --smoke_mode --smoke_seconds 30` |

Before the trees were evaluated together (`src/models/small_batch_forest.py`), the same API test gave
p50 `2.4 ms` and `410` requests/s. The scores are identical. Remembering every event for feedback costs
about a tenth of the throughput.

Older, longer runs on another machine are in [`docs/benchmark_report.md`](docs/benchmark_report.md),
[`docs/soak_report.md`](docs/soak_report.md) (6 hours) and `artifacts/live_run_summary.json`. They were
measured before the changes under "Unreleased" in [`CHANGELOG.md`](CHANGELOG.md).

## Example Output

Sample request:

```bash
curl -X POST http://127.0.0.1:8000/detect_drift \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "manual_1",
    "ts": 1730000000.0,
    "entity_id": "acct_000001",
    "amount": 120.0,
    "merchant_id": "m_0001",
    "merchant_category": "electronics",
    "country": "US",
    "channel": "web",
    "device_type": "desktop"
  }'
```

Representative response:

```json
{
  "status": "scored",
  "event_id": "manual_1",
  "drift_active": false,
  "drift_reasons": [],
  "is_anomaly": false,
  "score": 0.1842,
  "threshold": 0.8123
}
```

An event that is flagged also gets `reasons`, a list of sentences.

## Demo

`docker compose up --build` starts the service with Prometheus and Grafana and shows drift being
detected after about three and a half minutes. See [`docs/demo.md`](docs/demo.md).

## Production

```bash
cp .env.example .env     # then fill in the keys
docker compose -f docker-compose.prod.yml up -d --build
```

- [`docs/deployment.md`](docs/deployment.md): setup, updates and limits, such as one instance per stream
- [`docs/security.md`](docs/security.md): what is protected and what you still have to provide
- [`docs/runbook.md`](docs/runbook.md): what to do when an alert fires

## How to Run

### Step 1: Clone repository

```bash
git clone <your-repo-url>
cd realtime-ml-drift
```

### Step 2: Install dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements-dev.txt
```

### Step 3: Run application

Generate a deterministic stream:

```bash
python scripts/generate_stream.py --config configs/dev.yaml --out data/raw/streams/dev_stream.jsonl
```

Start the API:

```bash
export PYTHONPATH=.
python scripts/run_api.py --config configs/dev.yaml
```

Optional checks:

```bash
curl http://127.0.0.1:8000/health
curl http://127.0.0.1:8000/metrics
curl http://127.0.0.1:8000/alerts?limit=20
```

## Tech Stack

- `Python 3.11`
- `FastAPI`
- `Uvicorn`
- `Pydantic`
- `scikit-learn`
- `River`
- `NumPy`
- `SciPy`
- `Prometheus`
- `Structlog`
- `Docker`
- `Kafka` support for streaming ingestion

Note:

- `HuggingFace` and `FAISS / Vector DB` are not used in the current implementation.
- The “embedding / retrieval” layer in this project is a streaming feature and scoring layer rather than vector search.

## Failure Cases

The system is realistic about failure modes and includes guardrails, but it is not immune to production issues.

- `False drift alarms`: campaigns and holidays trigger alerts even when the system is healthy. Daily patterns do too, unless `drift.raw_inputs.cycle` is set
- `Silent drift`: slow-moving distribution changes may degrade model quality before thresholds are crossed
- `Adaptation hides incidents`: automatic threshold movement can suppress true anomalies if guardrails are too weak
- `State blow-up`: sudden growth in entity cardinality can pressure memory if window and eviction settings are misconfigured
- `Operational overload`: sustained lag or queue pressure can require freezing adaptation and prioritizing service stability

## Future Work

- Add dashboard screenshots and a short demo video
- Expand live evaluation with longer soak tests and multi-node deployment scenarios
- Test on real fraud with card ids (IEEE-CIS)
- Add richer drift labeling
- Support automated experiment tracking for benchmark and threshold-sweep runs
- Add tested Kubernetes manifests
