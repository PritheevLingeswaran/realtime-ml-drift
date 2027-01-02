# DriftGuard: Watch the World Live

Watches **the weather of the whole world** and **the edits of Wikipedia** live, warns when something looks wrong, says
why, and learns from what turns out to be true.

### 👉 [Open the live website](https://realtime-ml-drift.vercel.app)

![Python](https://img.shields.io/badge/Python-3.11-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-API-009688)
![scikit-learn](https://img.shields.io/badge/scikit--learn-ML-F7931E)
![Prometheus](https://img.shields.io/badge/Prometheus-Metrics-E6522C)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED)

[![Play the video: how DriftGuard works, explained in 5 minutes](docs/images/video.jpg)](https://realtime-ml-drift.vercel.app/video/driftguard.mp4)

## What It Does

1. **Scores** every weather reading and every edit within milliseconds. About 5,000 stations report at least once an hour.
2. **Explains** each alert: "Air pressure 989 hPa, usually about 1,020 hPa."
3. **Learns** from official storm warnings and from edits that other editors undo. A new model first runs silently, and is
   used only after a person approves it.
4. **Notices drift:** when the data in general changes, it warns that the model may no longer fit.

![The dashboard watching weather stations, then Wikipedia](docs/images/dashboard.gif)

*Live weather and live edits of 1 January 2027, sped up.*

It does not forecast the weather, and it cannot tell whether a fact is true. For your safety, follow official warnings.

## Results

How many of the flagged 1% were right, on real data the model had not seen:

| Test | Best simple alternative | This project |
| --- | ---: | ---: |
| Weather in the USA, a stormy week in December | 34% | **62%** |
| Weather in the USA, four periods in December | 18% | **25%** |
| Weather in the USA, July | 9% | **23%** |
| Weather in the USA, Hurricane Helene 2024 | **66%** | 53% |
| Weather in Canada, four periods in December | **35%** | 24% |
| Weather in Europe, December | 20% | 20% |
| Wikipedia, Thursday | 30% | **51%** |
| Wikipedia, Sunday | 20% | **42%** |

Right means: under an official warning, or undone later. The alternatives are the strongest gusts, and Wikipedia's own score,
which has a harder task. So for weather, learning from warnings helps in the USA in most periods, but not in a hurricane, and not in other countries. In
calm weeks, most alerts are false. At this setting most cases are missed: it finds 6 to 9% of the readings under a warning in the December,
July and hurricane tests, and 12% to 19% of the undone edits. The smaller Wikipedia model of the website reaches about 40%.
[All tests and their limits](docs/evaluation_public_data.md)

## How It Works

```mermaid
flowchart LR
  A[Live stream] --> B[Features per station<br>or editor]
  B --> C[Model scores it]
  C --> D[Alert with reasons]
  E[Official warnings,<br>undone edits, people] --> F[Train a new model]
  F --> G[It runs silently<br>and is compared]
  G -->|a person approves| C
```

- **Models:** an Isolation Forest finds the unusual, and gradient boosted trees learn from reports.
- **Website:** it needs no server. GitHub trains the models, and your browser fetches new data and scores it.
- **Service:** FastAPI, SQLite, Prometheus and Grafana, in Docker, with Kafka or an API as input.
- **Any other stream:** one small file describes the events, see [`docs/use_cases.md`](docs/use_cases.md).

## Run It

**Windows:** install Python 3.11 with `winget install Python.Python.3.11`, download this page as a ZIP (**Code**, then
**Download ZIP**), unpack it, and double-click `start_windows.bat`.

**Mac and Linux:**

```bash
git clone https://github.com/PritheevLingeswaran/realtime-ml-drift.git
cd realtime-ml-drift
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=. python scripts/run_all.py --config configs/live_weather.yaml
```

Open http://localhost:8000. It first reads the last hours, which takes two to three minutes.
[Wikipedia, training and tests](docs/demo.md#run-it-yourself)

## Limits

- An official warning is not the same as danger, and an undone edit is not always bad.
- Outside the USA, weather alerts are no better than simply flagging the strongest gusts.
- A weather model gets old: one from December was no better than the simple rule in July. So it is trained again all the time.
- The website scores only while someone looks at it.
- The service runs as one instance per stream.

## More

[Questions, bugs and speed](docs/questions.md) · [Design](docs/architecture.md) · [Decisions](docs/decisions.md) ·
[Trade-offs](docs/tradeoffs.md) · [Failures](docs/failure_cases.md) · [Demo](docs/demo.md) ·
[Deployment](docs/deployment.md) · [Security](docs/security.md) · [Runbook](docs/runbook.md) · [Changes](CHANGELOG.md)

Data: [NOAA](https://aviationweather.gov), [National Weather Service](https://www.weather.gov/documentation/services-web-api),
[Iowa Environmental Mesonet](https://mesonet.agron.iastate.edu) and
[Wikimedia](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service). None of them endorses this project.
