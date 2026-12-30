# Realtime ML Drift Detection System

Watches a stream of events, flags what is unusual, says why, learns from people's answers, and notices when
things change. Made for card payments first, and usable for logins, machines or [your own events](docs/use_cases.md)
by describing them in one small file.

![Python](https://img.shields.io/badge/Python-3.11-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-API-009688)
![scikit-learn](https://img.shields.io/badge/scikit--learn-ML-F7931E)
![River](https://img.shields.io/badge/River-Online%20Drift-0A7E8C)
![Prometheus](https://img.shields.io/badge/Prometheus-Metrics-E6522C)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED)

![The dashboard watching payments, then logins, then a machine](docs/images/dashboard.gif)

*Recordings of the service with simulated payments, invented logins, real machine readings and real Wikipedia
edits, sped up. A model
that learned from reports takes over, and later the service notices a change.
[Open it in your browser](https://realtime-ml-drift.vercel.app).*

## The Project in Two Minutes

Take card payments. They arrive one by one. For each one, the service decides within about a millisecond whether it looks
suspicious, and says why.

1. **It scores.** At first nobody knows which payments are fraud, so a model looks for *unusual* ones.
2. **It explains.** "Amount 751.72 is 9 times this account's average of 85.51."
3. **It learns.** People mark alerts as fraud or not. A second model learns from that, runs silently next to
   the first, and is used only after a person approves it.
4. **It notices change.** When customers behave differently than before, that is *drift*, and the model may no
   longer fit. The service warns, and stops adjusting its threshold until the change has passed or someone
   accepts it as the new normal.

On five later months of simulated card payments, the model that learned from feedback found 95% of the
frauds. The first model found 55%, with about the same number of alerts.

**Not only for payments.** The code does not know what a payment is. A file such as
[`configs/use_cases/machines.yaml`](configs/use_cases/machines.yaml) names the fields and the words, and features,
models, reasons and dashboard follow from it. On real sensor data of a metro compressor, a model that learned
from one air leak found two of the three later ones within an hour.

![The same page for a machine: flagged readings of a compressor, with the values behind them](docs/images/machines.png)

![Alerts with reasons, and buttons to mark them as fraud or not fraud](docs/images/alerts.png)

![Learning from answers: report, train, compare, switch, and how good each model was](docs/images/learning.png)

**Watch something real, live.** With one command it follows English Wikipedia while people edit it, usually one or two
seconds behind. When editors undo an edit, it learns from that by itself. Of the edits it was most sure about (1%),
46% really were undone later, against 27% for the simple rule "newest editors first".
[How to run it](docs/use_cases.md#watch-something-real-live).

![Flagged edits of Wikipedia with the reasons](docs/images/wikipedia.png)

**More:** [Results](#results) · [Questions and answers](#questions-and-answers) ·
[Bugs worth telling](#bugs-worth-telling) · [Limits](#limits) · [How to run](#how-to-run)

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

This data is simulated and its fraud looks the same all year, so expect less in real life.

**On real fraud.** 284,807 real European card payments, learned from day one and tested on day two. They have no
card ids, so the bank's own features replace the card history this service would use. Frauds found when 1%
of payments are flagged:

| Inputs | Anomaly model | Fraud model |
| --- | ---: | ---: |
| With the bank's features | 51% | 86% |
| Amount and hour only | 2% | 8% |

Learning from reported fraud works on real fraud too, but only with good inputs.

**Drift alarms.** On the simulated payments, comparing each hour
with the same hour in the past cut drift alarms from 187 to 5, all in the Christmas season.
[`docs/evaluation_public_data.md`](docs/evaluation_public_data.md) has the details, tests on real
payments and orders, and what this does not show.

**On a machine instead of payments.** Seven months of real readings from a compressor on a metro train, with
four air leaks reported by its operator. The models learned until mid-May, which includes one leak:

| Flagging 3% of the readings | Anomaly model | Learned model |
| --- | ---: | ---: |
| Flagged readings that belong to a leak | 4% | 70% |
| Days per week with a false alert | 6.5 | 0.1 |
| Later leaks found | flags almost every day, so no use | 2 of 3, each within an hour |

It missed the last and shortest leak completely.

**On live Wikipedia.** Learned from one day of real edits and the ones undone in it, tested on the next nine hours
(30,761 edits, 2.6% undone later):

| Flagging 1% of the edits | Anomaly model | Newest editors first | Learned model |
| --- | ---: | ---: | ---: |
| Flagged edits that were undone later | 2% | 27% | 46% |
| Undone edits that were flagged | 1% | 10% | 18% |

Most undone edits are missed: without reading the text, many look like any other. Looking only for the unusual is
no better than guessing here.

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
| API, 1 client | p50 `0.7 ms`, p95 `1.3 ms`, p99 `1.5 ms`, `1230` requests/s | `scripts/load_test_api.py` |
| API, 3 clients | p50 `1.2 ms`, p95 `2.9 ms`, p99 `8 ms`, `1550` requests/s | `scripts/load_test_api.py` |
| Stream, one event at a time | `4200` events/s, no drops or crashes in 30 seconds | `scripts/soak_test.py --smoke_mode --smoke_seconds 30` |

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

### On Windows, the short way

1. Install Python 3.11: open **PowerShell** and run `winget install Python.Python.3.11`
2. On this page, click **Code**, then **Download ZIP**, and unpack it
3. Double-click `start_windows.bat` in the unpacked folder

The first start installs what is needed and takes a few minutes. Then your browser opens with Wikipedia live. For
invented payments instead, run `start_windows.bat demo` in a terminal. The steps below are for everything else.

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

## Questions and Answers

**Why not a fraud model from the start?**
It needs known frauds, and a new service has none. The anomaly model covers the time until there are enough
reports. At least 50 are required.

**Why is a new model not used automatically?**
It can be worse, and recent traffic may contain the very attack we want to catch. Someone could also send
wrong reports on purpose. So it scores silently first, and one call goes back to the old model.

**How do you know the 95% is not just luck or a leak?**
The model learned from January to September and was tested on October to March. All settings were chosen on
the first months, and the code was committed before the test, which was run once. Payments are scored in
their real order, using only what was known at that moment. It is still simulated data.

**Did you test on real fraud?**
Yes, on real European card payments. With the bank's features, the fraud model found 86% and the anomaly model
51%, both flagging 1% of payments. With only amount and hour it found 8%. So the learning works, and the
inputs matter more than the model.

**What happens when a new kind of fraud appears?**
The fraud model gets weaker: it found 53% to 93% of the fraud in categories it had never seen fraud from,
instead of nearly 100%. That is why the anomaly model keeps scoring next to it.

**What is the difference between an anomaly and drift?**
An anomaly is one unusual payment. Drift means that payments in general have changed.

**How is drift found?**
Recent payments are compared with a reference using statistical tests (KS, PSI and others), on the raw
fields as well as on the features. It can compare each hour with the same hour before, because people buy
other things at night. That cut false alarms on card payments from 187 to 5.

**Why does the alert threshold stop moving during drift?**
Otherwise it would get used to the change, and a real attack would slowly stop raising alerts.

**What happens when the service restarts or crashes?**
A normal restart loses nothing and gives identical scores. After a crash, up to 60 seconds of history can be
missing. Payments that arrive twice are counted once, as long as their id is remembered.

**Can it run on several machines?**
Not on the same stream, because recent history is in memory. Traffic can be split by account, with one
instance for each part. Sharing the history, for example in Redis, would be the next step.

**Does it work with live data?**
Yes. It follows the public stream of Wikipedia edits as they happen. For a company, events would come through
the API or Kafka in the same way.

**Is it only for payments?**
No. Payments are the use case with the most tests. Logins and machines come with it, and other events need one
file that describes them, see [`docs/use_cases.md`](docs/use_cases.md). Payment scores stayed identical, to the
last digit, when the code was made general.

**Why trees and not deep learning?**
The input is a short table of numbers and categories. Trees are strong there, train in seconds, answer in
a fraction of a millisecond, and need no GPU.

## Bugs Worth Telling

| What went wrong | Cause | Fix |
| --- | --- | --- |
| Normal traffic looked like drift | The reference was learned while the time windows were still filling up | Wait until they are full: `burn_in_seconds` in `src/streaming/runner.py` |
| The threshold kept moving during drift | The drift flag was cleared between two checks, so it was on for 1 of 200 events | Keep the last verdict until the next check: `src/drift/monitor.py` |
| A huge payment raised the score of the *next* payment | The model only saw the history, not the payment itself | `amount` is now an input: `src/feature_engineering/window_store.py` |
| Saving feedback nearly halved the speed | Two threads passed Python's global lock back and forth for every row | One SQL statement per batch: `src/feedback/store.py` |
| My own test showed too few alerts | The evaluation reused a threshold that had already seen the test period | A new threshold for each model: `scripts/evaluate_fraud_model.py` |

## Limits

- **The card history features are untested on real fraud.** The real data has no card ids. The best public
  dataset that has them, IEEE-CIS, needs a Kaggle login.
- **One instance per stream.** A restart is a short outage.
- **Logins were tried on invented data only.** Machines were tested on one real compressor.
- **Reports are trusted.** The model learns wrong things from wrong reports. That is why sending them needs
  the admin key.
- **Speed was measured on one machine**, without a real network.

## Future Work

- Expand live evaluation with longer soak tests and multi-node deployment scenarios
- Test on real fraud with card ids (IEEE-CIS)
- Add richer drift labeling
- Support automated experiment tracking for benchmark and threshold-sweep runs
- Test logins on real data
- Add tested Kubernetes manifests
