# Demo

## Run it yourself

The [README](../README.md#run-it) has the first steps.

**On Windows**, the first start installs what is needed and takes a few minutes. Then your browser opens with the live weather.
For Wikipedia, run `start_windows.bat wikipedia` in a terminal.

**On Mac and Linux**, use `configs/live_wikipedia.yaml` for Wikipedia. It downloads almost 2 GB at the first start and about
300 MB per hour.

**To let it learn**, unlock "It learns from your answers" with the key `change-me` and press **Train on reports**. The new model
first has to score 1,000 new readings silently, which takes between 5 and 40 minutes. Then press **Use version 2**.

**To run the tests**, which need no internet:

```bash
pip install -r requirements-dev.txt
python -m pytest
```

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
| a few seconds later | The raw `amount` checks fire and the status turns to `DRIFT` |
| about 4:00 | The slower window-feature score crosses its limit too |

Prometheus is at http://localhost:9090. Its Alerts page shows `DriftDetected` about a minute after the
status changes. To run another config: `RTML_CONFIG=configs/dev.yaml docker compose up`.
Kafka is optional: `docker compose --profile kafka up`.

## The dashboard

Open http://localhost:8000. It shows whether events look normal, every alert with its reasons, how the
model learns from your answers, and how the service is doing. Marking alerts and changing the model need
the admin key (`change-me` in the demo).

## The public website

https://realtime-ml-drift.vercel.app has no server, and is live anyway:

1. GitHub trains the models: the weather every hour at best, Wikipedia every three hours at best
   (`.github/workflows/live.yml`). `scripts/publish_live.py` and `publish_live_wikipedia.py` score the last day, learn from official
   warnings and undone edits, and pack the model into one file, on the branches `live-data` and `live-data-wikipedia`.
2. The page loads that file (0.4 and 0.1 MB) and what has happened since then.
3. About once a minute it fetches what is new and scores it in the browser (`frontend/js/live_*.js`). `tests/test_live_page.py`
   checks that scores, alerts and reasons are the same as those of the service.

**It never plays a recording, and nobody has to do anything to keep it live:**

| If this fails | The page |
| --- | --- |
| GitHub makes no new model | goes on with the last one, however old it is |
| The model cannot be loaded | uses the copy in `frontend/models`, which is part of the website |
| The official weather file | reads the archive of Iowa State University |
| Wikipedia's list of recent changes | listens to Wikipedia's official streams |
| A file of the page itself does not arrive | waits for the website, and loads once more |
| All sources of a page at once | says "Reconnecting", tries again every minute, and goes on by itself |

- **Weather** comes from aviationweather.gov, passed on by Vercel (`frontend/vercel.json`), or else from the archive of Iowa State
  University, which is some minutes behind. Averages can go back some hours more than a day.
- **Wikipedia** comes from its [list of recent changes](https://www.mediawiki.org/wiki/API:RecentChanges). That is about 0.03 MB per
  minute instead of 5, but it does not say how many words and sources changed. So the model of the page is a smaller one: in the
  tests on two days, 39% and 40% of the flagged edits were undone, compared with 51% and 42% for the full one. Wikipedia limits
  how much one address may ask, for example in a large office. The page then uses the
  [streams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service), which need 1 to 3 MB per minute, and stops them
  while nobody looks at the page. It starts with the last six minutes then, so some editors are judged by less than an hour at first.
- The edits of the last day are kept in the cache of GitHub Actions, without names. The published files name no edit and no editor.
- The threshold and the drift score are those of the last training.
- **GitHub skips most scheduled runs.** With one per hour, it started one in the first nine hours. So the schedule asks six times
  an hour, and each run looks after both models: `.github/model_age.sh` finds out which one is old, and if none is, the run ends
  after a few seconds.
- **The page does not need a punctual timer.** Of the weather, it loads at most the
  last 12 hours. If the model is older than that, its averages count as little as six readings. Flagging 1%, 57 to 58% of the alerts are right with a
  model of two or three days, compared with 63% for the service. Without that change it was 50% after one day. For
  Wikipedia, it is 34% with a model of four days, compared with 39%. `scripts/evaluate_page_models.py` measures both.
  A model that is months old was not good: one from December found dangerous weather in July no better than a simple rule.
- GitHub stops scheduled runs after 60 days without activity in the repository. The page stays live, but its model gets older until
  the runs are switched on again under Actions.
- Each `live-data` branch holds a single commit that is replaced every time.

## Detection results by drift type

```bash
PYTHONPATH=. python scripts/evaluate_drift_scenarios.py --config configs/demo.yaml --first-seed 101 --seeds 20
```

Settings were chosen on seeds 1 to 5. These results are for seeds 101 to 120, saved in
`artifacts/drift_scenarios.json`. "Before" is the same test without the raw input checks.

| Drift type | Detected before | Detected now | Recall before | Recall now | Median delay before | Median delay now |
| --- | --- | --- | --- | --- | --- | --- |
| Amounts double | 20 of 20 | 20 of 20 | 0.43 | 0.94 | 3500 events | 500 events |
| 3% of amounts spike 12x | 0 of 20 | 20 of 20 | 0.00 | 0.85 | never | 900 events |
| New categories (19% of traffic) | 0 of 20 | 20 of 20 | 0.00 | 0.94 | never | 500 events |

There were no false alarms before or after. Smaller changes are left to the `small_drift` warning,
which looks at 5000 events instead of 1000. It noticed a 10% rise in amounts in 20 of 20 streams
(without it: 13) and a new category with 1% of traffic in 20 of 20 (without it: none), typically
after 3400 to 3700 events and without false warnings.

All traffic here is synthetic and steady. For data with daily patterns, see
[`evaluation_public_data.md`](evaluation_public_data.md).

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
