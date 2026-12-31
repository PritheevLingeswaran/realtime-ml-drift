# DriftGuard: Watch the World Live

Watches things as they happen, warns when something looks wrong, says why, and learns from what turns out to be
true. Right now it watches two live streams that everybody knows: **the weather of the whole world** and **the
edits of Wikipedia**.

![Python](https://img.shields.io/badge/Python-3.11-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-API-009688)
![scikit-learn](https://img.shields.io/badge/scikit--learn-ML-F7931E)
![Prometheus](https://img.shields.io/badge/Prometheus-Metrics-E6522C)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED)

![The dashboard watching weather stations, then Wikipedia](docs/images/dashboard.gif)

*Recordings of the service with real data, sped up. **[Watch both live in your browser](https://realtime-ml-drift.vercel.app)**.*

## The Project in Two Minutes

Take the weather. About 5,000 stations around the world send a reading at least once an hour, about 150 per
minute on average. For each one, the service decides within milliseconds whether it stands out, and says why.

1. **It scores.** At first it only knows what is *usual*, so it looks for readings that are unusual.
2. **It explains.** "Air pressure 989 hPa, usually about 1,020 hPa."
3. **It learns.** In the USA, the weather service publishes official warnings. A second model learns from them
   what dangerous weather looks like. It runs silently next to the first, and is used only after a person approves it.
4. **It notices change.** When readings in general differ from before, that is *drift*, and the model may no
   longer fit. The service warns and stops adjusting its alert threshold until that has passed or someone accepts it.

With Wikipedia it is the same: editors undo bad edits, and the service learns from that which edits will be undone. It
sees what happened to the text and its sources, and the warning signs of Wikipedia's filters, such as "possible vandalism".

![Flagged weather readings with the reasons](docs/images/weather.png)

**It does not forecast the weather**, and it is a demonstration. For your safety, follow official warnings.

**More:** [Results](#results) · [Questions and answers](#questions-and-answers) ·
[Bugs worth telling](#bugs-worth-telling) · [Limits](#limits) · [How to run](#how-to-run)

## Results

The two weather results and the Wikipedia Thursday were run again after bugs were fixed. The other tests were run once. Numbers are for flagging the 1% of which the
model is most sure. [`docs/evaluation_public_data.md`](docs/evaluation_public_data.md) has the details.

**Weather.** Learned from five days of readings and official warnings at 800 US stations, tested on the next three
days. 6 to 7% of all readings fall under an official warning or advisory.

| Flagged readings that were under an official warning | Anomaly model | Strongest gusts first | Learned model |
| --- | ---: | ---: | ---: |
| At the same stations | 26% | 32% | **61%** |
| At 400 stations it had never seen | 40% | 49% | **65%** |

**Wikipedia.** Learned from one day of edits, tested on the next ten hours. About 3% of all edits are undone later.

| Flagged edits that were undone later | Newest editors first | Wikipedia's own score | Learned, without the text | Learned model |
| --- | ---: | ---: | ---: | ---: |
| Thursday | 26% | 30% | 40% | **51%** |
| Sunday, looked at only once | 11% | 20% | 35% | **42%** |

Wikipedia's own score has a harder task: one model for all languages. A few people with many undone edits weigh a lot. If each
editor counts only once, it is 38% and 35%.

**What both show:** looking for the unusual is not enough. Learning from what turned out to be true is much better,
also than a simple rule.

At this setting most cases are missed: about 10% of the readings under a warning are flagged, and 12% to 19% of the undone edits.
Flagging more finds more, with more false alerts.

**Earlier tests.** The service was first built and tested on card payments, including real fraud. The fraud model
found 86% of real frauds with the features of a bank, and 8% with only amount and hour: inputs matter more than
the model. Those tests also cover drift detection. They are in the same document.

## How It Works

```mermaid
flowchart LR
  A[Live stream<br>weather, Wikipedia,<br>or Kafka and API] --> B[Check and queue]
  B --> C[Features per station or editor<br>compared with its last hours]
  C --> D[Model scores it]
  D --> E{Above the threshold?}
  E -->|yes| F[Alert with reasons]
  G[Official warnings,<br>undone edits, or people] --> H[Reports]
  H --> I[Train a new model]
  I --> J[It runs silently and is compared]
  J -->|a person approves| D
```

- **Models:** an Isolation Forest for the unusual, and gradient boosted trees for what was reported.
- **Reasons:** each value is replaced by a typical one, and the model is asked again. What changes its mind is the reason.
- **Restarts:** state is saved, so a restart continues where it stopped and counts nothing twice.
- **Any other stream:** the code does not know what weather is. One small file describes the events, see
  [`docs/use_cases.md`](docs/use_cases.md).

[`docs/architecture.md`](docs/architecture.md) explains the design.

## Questions and Answers

**Is this really live?**
Yes. Weather readings are fetched every minute. Wikipedia edits are scored about 20 seconds after they were made, and
there every alert links to the edit. The [public website](https://realtime-ml-drift.vercel.app) is live too, without a
server: GitHub trains the models every few hours, and your browser fetches and scores what is new. For Wikipedia it uses a
smaller model, because the full streams are too large for a browser.


**Does it predict the weather?**
No. It notices dangerous or unusual weather as it happens. Forecasting needs satellites, physics and huge computers.

**How does it know what is dangerous?**
From official warnings and advisories for wind, snow, ice, fog, heat, cold and storms. They exist here for the USA only.
Stations elsewhere are watched but not learned from. A storm in another country without a known warning would
otherwise teach the model that storms are harmless.

**Then why should it work in the rest of the world?**
I tested it at 400 stations it had never seen, and it was as good there. They were in the USA too, though. Other
climates are not tested.

**Can it tell whether something on Wikipedia is true or fake?**
No program can do that reliably. It finds the edits that most need a human check and says why, for example: a new
editor, a source removed, and a warning of "possible vandalism".

**Why is a new model not used automatically?**
It can be worse, and anyone can undo an edit on Wikipedia to influence it. So it scores silently first, a person
decides, and one click goes back.

**What is the difference between an anomaly and drift?**
An anomaly is one unusual reading. Drift means that readings in general have changed.

**What happens when the service restarts or crashes?**
A normal restart loses nothing. After a crash, up to 60 seconds of history can be missing. Events that arrive twice are
counted once.

**Can it run on several machines?**
Not on the same stream, because recent history is in memory. A stream can be split, with one instance for each part.

**Why trees and not deep learning?**
The input is a short table of numbers. Trees are strong there, train in seconds and answer in a fraction of a
millisecond.

## Bugs Worth Telling

| What went wrong | Cause | Fix |
| --- | --- | --- |
| "Time is between 12:00 and 13:00" was the reason for weather alerts | With one day to learn from, the model remembered when it had been foggy | The hour is no input for weather: `use_hour` in `configs/use_cases/weather.yaml` |
| After a restart, a whole day of weather was counted twice | The service remembered the last 200,000 readings, but a day has 207,000. The oldest counted as new and pushed out the next, and so on | Remember 400,000: `dedupe_cache_size` in `configs/live_weather.yaml` |
| One bad download froze the weather stream forever, without an error | The missing header raised `StopIteration` in another thread. Python cannot pass that on, so the service waited for an answer that never came | Raise a normal error and try again: `src/streaming/weather_source.py` |
| "The weather has changed" was on nearly all the time | It compared today with yesterday, and the weather is different every day. I had only tested the first day | Limits above the normal change between days, checked with real days and made-up faults: `configs/use_cases/weather.yaml` |
| The model learned that thunderstorms are harmless | Past warnings were looked up every two hours, but storm warnings are shorter. 17 of 18 were missed | Ask for storm warnings by time span: `add_storms` in the same file |
| My Wikipedia result was too good: 66% | It counted edits that were already undone before the service could flag them. That helps nobody | Leave them out, and test on another day too: 51% and 42% |
| Every restart downloaded 2 GB again | The Wikipedia stream always started six hours back | Go on one hour before the last scored edit: `src/streaming/wikipedia_source.py` |
| Normal traffic looked like drift | The reference was learned while the time windows were still filling up | Wait until they are full: `burn_in_seconds` in `src/streaming/runner.py` |
| The threshold kept moving during drift | The drift flag was cleared between two checks, so it was on for 1 of 200 events | Keep the last verdict until the next check: `src/drift/monitor.py` |
| Saving events nearly halved the speed | Two threads passed Python's global lock back and forth for every row | One SQL statement per batch: `src/feedback/store.py` |
| The dashboard stayed empty on Windows | Windows often registers `.js` files as plain text, and browsers refuse to run that | The service sets the type itself: `src/api/app.py` |

## Limits

- **An official warning is not the same as danger.** Warnings cover large areas and start early, so some readings under a
  warning look harmless. They count as missed.
- **The weather test covers eight days in one December.** Heat, hurricanes and tornadoes hardly occur in it.
- **It does not check facts.** It finds Wikipedia edits that need a look. Whether they are true, a person has to decide.
  And undone is not always bad.
- **The public website only works while someone looks at it.** Nothing is scored when no page is open.
- **One instance per stream.** A restart is a short outage.

## Speed

Measured in a small cloud container (Intel Xeon 2.3 GHz, one core for the service), with clients on the same machine.

| What | Result | Command |
| --- | --- | --- |
| API, 1 client | p50 `0.7 ms`, p95 `1.3 ms`, p99 `1.5 ms`, `1230` requests/s | `scripts/load_test_api.py` |
| API, 3 clients | p50 `1.2 ms`, p95 `2.9 ms`, p99 `8 ms`, `1550` requests/s | `scripts/load_test_api.py` |
| Stream, one event at a time | `4200` events/s, no drops or crashes in 30 seconds | `scripts/soak_test.py --smoke_mode --smoke_seconds 30` |

## How to Run

### On Windows, the short way

1. Install Python 3.11: open **PowerShell** and run `winget install Python.Python.3.11`
2. On this page, click **Code**, then **Download ZIP**, and unpack it
3. Double-click `start_windows.bat` in the unpacked folder

The first start installs what is needed and takes a few minutes. Then your browser opens with the live weather. For
Wikipedia, run `start_windows.bat wikipedia` in a terminal. It downloads almost 2 GB at the first start and about 300 MB per hour.

### On Mac and Linux

```bash
git clone https://github.com/PritheevLingeswaran/realtime-ml-drift.git
cd realtime-ml-drift
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=. python scripts/run_all.py --config configs/live_weather.yaml     # or live_wikipedia.yaml
```

Open http://localhost:8000. It first reads the last hours, which takes two to three minutes. To let it learn, unlock
"It learns from your answers" with the key `change-me`, press **Train on reports**. The new model first has to score 1,000 new readings
silently, which takes between 5 and 40 minutes. Then press **Use version 2**.

### Tests

```bash
pip install -r requirements-dev.txt
python -m pytest
```

They run without the internet, on Linux and in part on Windows, for every change.

## In Production

`docker-compose.prod.yml` runs the service without root, with API keys, Prometheus and Grafana, and reads events from
Kafka or `POST /score`. See [`docs/deployment.md`](docs/deployment.md), [`docs/security.md`](docs/security.md) and
[`docs/runbook.md`](docs/runbook.md).

Why it is built this way: [`docs/decisions.md`](docs/decisions.md), [`docs/tradeoffs.md`](docs/tradeoffs.md) and
[`docs/failure_cases.md`](docs/failure_cases.md). To see drift in Grafana: [`docs/demo.md`](docs/demo.md).

## Sources

Weather readings: [aviationweather.gov](https://aviationweather.gov) (NOAA). Warnings: [api.weather.gov](https://www.weather.gov/documentation/services-web-api)
(National Weather Service). Past hours: [Iowa Environmental Mesonet](https://mesonet.agron.iastate.edu), Iowa State University.
Edits: [Wikimedia EventStreams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service).
None of them endorses this project.
