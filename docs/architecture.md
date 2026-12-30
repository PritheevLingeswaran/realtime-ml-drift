# Architecture

This is a streaming-first real-time ML system. There is no batch pipeline assumption.

## Component diagram

```mermaid
flowchart LR
  A[Streaming Source\n(synthetic | replay | Kafka | Wikipedia)] --> Q[Bounded Ingestion Queue\n(backpressure by default)]
  Q --> B[Validation + Schema\n(Pydantic)]
  B --> C[Online Feature Engineering\n(per-entity bounded window + incremental aggregates)]
  C --> D[Model Scoring\n(IsolationForest/ZScore, or fraud model)]
  D --> E[Score Normalization\n(sigmoid)]
  E --> F[Drift Monitor\n(KS + PSI + ADWIN)]
  F --> G[Threshold Controller\n(guarded adaptation)]
  G --> H[Alert Store\n(idempotent + JSONL sink)]
  G --> R[Feedback Store\n(scored events, SQLite)]
  R --> T[Fraud Model Training\n(on request, shadow first)]
  T --> D
  G --> S[State Snapshot Store\n(periodic save + restore)]
  G --> I[Metrics + Logs\n(Prometheus + JSON)]
  H --> J[FastAPI\n/alerts,/state]
  D --> J[FastAPI\n/score]
  J -->|/feedback| R
  I --> J[FastAPI\n/metrics]
```

## Key design choices (production-like)

- **Bounded state:** capped events per entity, idle entities are forgotten, and the number of entities is capped.
- **Backpressure-first ingestion:** bounded queue blocks producers by default to avoid silent drops.
- **Explicit overload policy:** `streaming.ingestion.overload_policy=backpressure` is the default; `drop` is opt-in, metered, alerted, and audited.
- **Idempotent processing:** duplicate `event_id` is skipped so windows/alerts are not double-mutated.
- **Restart-safe idempotency:** snapshot persists recent `event_id` dedupe state so a replay immediately after restart still suppresses duplicates.
- **Deterministic replay:** JSONL stream with stable event IDs makes debugging reproducible.
- **Durable restart:** the snapshot is restored on startup. The model is refitted from its saved training rows with the same seed, which gives identical scores. A snapshot that does not fit the config is set aside.
- **Self-healing stream:** a failed source is restarted with growing waits, and readiness shows it.
- **Dead letter topic:** a record that cannot be processed is set aside, so it never blocks its partition.
- **Learning from people:** scored events wait in SQLite until someone says whether they were fraud. A worker thread does all the writing, so the disk never delays a score.
- **Alerts say why:** the model is asked again with usual values in place of the unusual ones. No explanation library, and no second model that could disagree with the first.
- **No blind retraining:** a second model can be trained and scores along unused. Someone compares the two and decides.
- **Guarded adaptation:** threshold tuning pauses during drift and respects cooldown/step limits.
- **Circuit breaker:** high processing lag freezes adaptation and emits critical operational alert.
- **Observability-first:** JSON logs and Prometheus metrics are first-class output.
- **Loss accounting:** `dropped_events_total`, `drop_rate`, queue depth, and lag histograms make overload visible instead of silent.
- **Operational control plane:** `/state` exposes runtime health; admin actions are API-key protected and leave audit logs with actor/reason.
