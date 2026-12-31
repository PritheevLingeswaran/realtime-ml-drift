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

https://realtime-ml-drift.vercel.app has no server, and shows the weather live anyway:

1. Every hour, `.github/workflows/live.yml` runs `scripts/publish_live.py`. It scores the last 24 hours, trains the model on
   official warnings, and packs the model and the averages of each station into one file on the branch `live-data`.
2. The page (`frontend/js/live.js`) loads that file, about 0.4 MB, and the readings since then.
3. About once a minute it fetches new readings and scores them in the browser. `tests/test_live_page.py` checks that the scores,
   alerts and reasons are the same as those of the service.

- The newest readings come from aviationweather.gov, passed on by Vercel (`frontend/vercel.json`). If that fails, the page uses
  the archive of Iowa State University, which is some minutes behind. If the model is missing or older than 12 hours,
  it plays the recording.
- The threshold and the drift score are those of the last hourly run. Averages can go back an hour or two more than a day.
- GitHub can start the hourly run late, and stops it after 60 days without activity in the repository. It then has to be
  switched on again under Actions.
- `live-data` holds a single commit that is replaced every time.

A copy without a service, such as the one on Vercel, plays recordings of the weather and of Wikipedia (`frontend/demo`) if there is nothing live
and says so. To record them again: `PYTHONPATH=. python scripts/record_demo.py`.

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
