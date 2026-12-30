# Fraud model, feedback and alert reasons

The service starts with an anomaly model, because on day one nobody knows which payments are fraud. It
finds what is *unusual*. Once people have reported enough fraud, a second kind of model can learn what
*fraud* looks like. On test data it finds 95% of the frauds instead of 55%, with about the same number
of alerts ([results](evaluation_public_data.md#learning-from-reported-fraud)).

## How it works

```mermaid
flowchart LR
  A[Alert with reasons] --> B[Someone checks it]
  C[Customer or bank reports fraud] --> D
  B --> D[POST /feedback]
  D --> E[POST /admin/model/train?kind=fraud]
  E --> F[Shadow model: scores, but is not used]
  F --> G[GET /admin/model: compare]
  G --> H[POST /admin/model/promote]
  H --> A
```

1. **Report.** Send known frauds, and alerts that turned out fine. The dashboard has buttons for alerts.

   ```bash
   curl -X POST http://127.0.0.1:8000/feedback \
     -H "x-api-key: $RTML_ADMIN_API_KEY" -H "x-admin-actor: ann" -H "content-type: application/json" \
     -d '{"labels": [{"event_id": "e1", "is_fraud": true}, {"event_id": "e2", "is_fraud": false}]}'
   ```

   Report missed fraud too, not only alerts. Otherwise the model only learns what is already found.
2. **Train.** `POST /admin/model/train?kind=fraud` needs 50 known frauds (`feedback.min_frauds`).
3. **Compare.** The answer contains `test_on_newest_events`: a model trained on the older frauds is
   tested on the newer ones, next to the alerts that were really sent. Unreported fraud counts as a
   false alarm there, so both precisions look lower than they are.
4. **Promote**, or go back, as with [every other model](drift_strategy.md#replacing-the-model). The
   anomaly model scores along from then on. Events that only it flags are listed in
   `GET /admin/model` and may be a new kind of fraud.

`GET /feedback/quality?days=30` shows the precision and recall of each model version. Precision counts
only alerts that someone checked, recall only frauds that someone reported.

## Alert reasons

Every alert says why, in `/score`, `/alerts` and the dashboard:

> amount 751.72 is 9 times this account's average of 85.51; time is between 23:00 and 00:00 UTC

The service replaces each value by the usual one and asks the model again (`src/models/explain.py`). A
value is a reason if the alert would not have happened without it. If no single value is enough, the
fewest that are enough together are listed, at most three. It works for both kinds of model.

A reason explains the model, not the world. "Because of the hour" does not mean that the hour is
suspicious in itself.

## Design choices

| Choice | Why |
| --- | --- |
| Gradient boosted trees | Clearly better than a random forest on January to September, and trained in seconds |
| Strong regularization | Without it, results with fewer than 300 known frauds were useless |
| Hour, category, channel, country and device as extra inputs | Fraud depends on them, "unusual" hardly does |
| An event without a report counts as normal after 7 days | Nobody confirms normal payments. `feedback.label_delay_seconds` must be longer than reports usually take |
| All frauds, but at most 50,000 normal events with a higher weight | Nearly as good as using more, and much faster |
| SQLite | Reports come weeks later, so memory is not enough. One file needs no extra server |
| Saved as JSON | Loading a pickle can run foreign code |
| Admin key for feedback | Whoever labels events decides what the next model learns |

## Limits

- **It knows only the fraud it was shown.** For kinds of fraud missing from the training data, recall
  fell from about 100% to between 53% and 93%. Keep reporting, train again regularly, and watch what only
  the anomaly model flags.
- **`feedback.max_events` must cover the label delay.** The default of 2 million events (1.1 GB) covers 7
  days at up to 3 events per second. For more traffic raise it, or keep the events in a real database.
- Changing the feature list or the window size discards the snapshot and with it the trained model, and
  model versions start at 1 again. Reports stay, but older events lack new features and are skipped.
- `hour` is in UTC. If your customers live in several time zones, the model has to work around that.
