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

### Tests on outside data
- Add `scripts/evaluate_public_data.py` and [its results](docs/evaluation_public_data.md).
- New feature `amount`. The model used to see only earlier payments, so an unusual amount raised the
  score of the next payment instead of its own.
- `drift.raw_inputs.cycle` compares traffic with the same hours of the reference.
- `drift.small_drift` warns about smaller changes, with the alert `SmallDriftDetected`.

### Model updates and speed
- `/admin/model`: train a shadow model, compare it, promote it, and go back.
- Single events are scored about 15 times faster, with identical scores.
- Add `scripts/load_test_api.py`. The README shows current measurements.

### Learning from feedback
- `POST /feedback` says which events were fraud. `GET /feedback/quality` shows precision and recall
  per model version. The dashboard has buttons to mark alerts.
- `POST /admin/model/train?kind=fraud` trains [a fraud model](docs/fraud_model.md) on that feedback.
- Alerts and `/score` say why an event was flagged. `reason` used to be always `score>=threshold`.
- Add `scripts/evaluate_fraud_model.py`, and `scripts/evaluate_real_fraud.py` for real fraud.

### Live public website
- https://realtime-ml-drift.vercel.app shows the weather and Wikipedia live, without a server. GitHub trains the models every
  few hours, and the browser fetches and scores what is new about once a minute. See [the demo page](docs/demo.md#the-public-website).
- The website always shows live data. The recordings are gone. It uses a model of any age, has a copy of its own, listens to
  Wikipedia's streams if the list of recent changes is refused, and connects again by itself.
- The website does not need a punctual timer any more, because GitHub skips most scheduled runs. Each run now looks after
  both models, and stops after a few seconds if they are still new. `scripts/evaluate_page_models.py` measures what an old model costs.
- An open page no longer downloads hours of readings again every ten minutes while it waits for a new model.
- Test the weather model in July, in a hurricane, in four periods of December, and with the official warnings of Canada and Europe. The first result
  came from a stormy week and was too good for other weeks. The README shows all periods now.
- The page starts again by itself if one of its files does not arrive.
- Final check of the website. The page no longer waits for a service for good if the first answer is an error page, shows the
  edits of Wikipedia's streams at once and not a minute later, closes the streams when another page is opened, and asks the
  weather archive less often when it refuses.
- The weather training for the website tries each download again. If the archive stays silent, the page keeps its model.
- Explain the project in a 5-minute video. The README links to it.
- Shorten the README. Questions, bugs and speed are in `docs/questions.md`.
- Values between -0.5 and 0 no longer read "-0".

### What happened to the text of Wikipedia edits
- Edits now say how many words and sources were added or removed, and which warning signs the filters of Wikipedia
  saw. In tests on two days, 51% and 42% of the flagged ones were undone, compared with 40% and 36% without this.
- Edits are scored about 20 seconds after they were made, because the warning signs arrive a little later. The new
  streams are larger: almost 2 GB at the start and about 300 MB per hour.
- The dashboard shows warning signs in red, and for stations the kind of weather (`highlight` in the use case).
- Fix: one odd message stopped the Wikipedia stream, which then downloaded six hours again. So did every restart.
- Fix: undone edits were missed if they arrived late, or if only an older edit was taken back.
- Fix: undoing an own edit was called "undoes others". More warning signs are used, such as possible advertising.
- Fix: the test counted edits that were undone before they were scored. The results are lower without them.
- `scripts/evaluate_wikipedia.py` also compares with the risk score of the Wikimedia Foundation.

### Live weather, and a smaller project
- Remove what nothing used: 90 MB of old benchmark logs, the `evaluation` and `experiments` folders, six scripts of
  an older benchmark, four config files, outdated reports, and `python -m src` (use `scripts/run_all.py`).
- `configs/live_weather.yaml` watches about 5,000 weather stations all over the world and learns from official
  warnings in the USA. `start_windows.bat` starts it. It does not forecast the weather.
- Add `scripts/evaluate_weather.py` and [its results](docs/evaluation_public_data.md).
- Events can say `learn: false` if nobody can tell whether they were a problem. Use cases can leave out the hour of
  the day with `use_hour: false`. Alerts have `confirmed`, the answer that was reported.
- In live streams, alerts that nobody reports after a while count as wrong. Precision used to show 100% there.
- Fix: a broken download could freeze or crash the weather stream, and a station with a wrong clock was silenced.
- Fix: short storm warnings of the past were missed, and "10 km or more" was written in two ways.
- Fix: alerts that nobody can judge asked for an answer that could not be saved. They now have `learn: false`.
- Fix: "the weather has changed" was on nearly all the time from the second day on.
- Fix: live streams set off the lag switch on slow computers, which froze the threshold for good.
- Fix: a full disk stopped live streams. A new model could get the version number of an old one.
- Fix: "Time to answer" showed the start of slow streams for hours. Readings sent from the form are not learned from.
- Remove the use cases for logins, machines and the compressor, their recordings, and
  `scripts/evaluate_machine.py`. `payments` stays as the default for tests and benchmarks.

### Live data
- `configs/live_wikipedia.yaml` follows English Wikipedia live and learns from edits that editors undo.
- Add `scripts/evaluate_wikipedia.py` and its results, and a recording for the public dashboard.
- A use case can have a `link`, so that an alert leads to the event. Slow streams are shown per minute.

### Any kind of event
- `USE_CASE` or `use_case` chooses what the events are about, also with
  [your own file](docs/use_cases.md). Payment scores are identical to before.
- Numbers can be compared with the average of their own entity (`follow: [change]`), for sensors.
- Features have clearer names: `cnt_5m` is now `count`, `amt_sum_5m` `amount_sum`, `uniq_country_5m`
  `unique_country`, and so on. Old snapshots are not used.
- Add `GET /use_case`.
- The public copy of the dashboard has a recording for each use case.

### Dashboard
- New dashboard: one clear status, alerts with the values behind them, the steps from feedback to a new
  model, and service figures. It works on phones, with the keyboard, and in light and dark.
- Fix: the tabs did nothing, and the chart under "Processing lag" showed the drift score.
- The public copy plays a recording of the service. It used to be a page without any style.
- Nothing is loaded from other websites any more. Add `GET /history` for the last half hour.

### Behaviour changes
- `time_since_last` was always 0. It now measures the gap to the previous event.
- Amount statistics are exact. Rounding errors used to leak into the scores.
- Old snapshots are not used: the first start after this update is a clean one.
- Scripts that replay `dev_stream.jsonl` now use `configs/replay.yaml`. The benchmark threshold was
  recalibrated from 0.9965 to 0.9967, because both fixes above change scores.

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
