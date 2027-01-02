# Questions, Bugs and Speed

## Questions and Answers

**Is this really live?**
Yes. Weather readings are fetched every minute. Wikipedia edits are scored about 20 seconds after they were made, and
there every alert links to the edit. The [public website](https://realtime-ml-drift.vercel.app) is live too, without a
server: GitHub trains the models every few hours, and your browser fetches and scores what is new. For Wikipedia it uses a
smaller model, because the full streams are too large for a browser.

**Does it predict the weather?**
No. It notices dangerous or unusual weather as it happens. Forecasting needs satellites, physics and huge computers.

**How does it know what is dangerous?**
From official warnings and advisories for wind, snow, ice, fog, heat, cold and storms. The service uses those of the USA.
Stations elsewhere are watched but not learned from. A storm in another country without a known warning would
otherwise teach the model that storms are harmless.

**Does it work in the rest of the world?**
Not better than a simple rule. I compared it with the official warnings of Canada and Europe. Flagging the strongest gusts was as good
or better. Learning from Canadian warnings did not change that, so I left it out.

**Does it work in summer?**
Yes, but less well: in July, 23 to 29% of the alerts were right, and 9 to 10% with the simple rule. It has to learn from recent weather
for that. A model from December was no better than the simple rule.

**Does it notice a hurricane?**
Yes, but not better than a simple rule. During Hurricane Helene, 53 to 65% of the alerts of the learned model were right, and 66 to 72%
when flagging the strongest gusts. The days before were calm, so the model had seen few storms. The anomaly model reached 70 to 73%.

**Why are the numbers so different from week to week?**
In calm weeks there is hardly any dangerous weather to find. My first test was in a stormy week and gave 61%. Over four periods in
December it is 25%, and 18% with the simple rule. That is why I test several periods and several random choices of stations.

**Can it tell whether something on Wikipedia is true or fake?**
No program can do that reliably. It finds the edits that most need a human check and says why, for example: a new
editor, a source removed, and a warning of "possible vandalism".

**How does it find the reasons for an alert?**
It replaces each value by a typical one and asks the model again. What changes its mind is the reason.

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

## Speed

Measured in a small cloud container (Intel Xeon 2.3 GHz, one core for the service), with clients on the same machine.

| What | Result | Command |
| --- | --- | --- |
| API, 1 client | p50 `0.7 ms`, p95 `1.3 ms`, p99 `1.5 ms`, `1230` requests/s | `scripts/load_test_api.py` |
| API, 3 clients | p50 `1.2 ms`, p95 `2.9 ms`, p99 `8 ms`, `1550` requests/s | `scripts/load_test_api.py` |
| Stream, one event at a time | `4200` events/s, no drops or crashes in 30 seconds | `scripts/soak_test.py --smoke_mode --smoke_seconds 30` |
