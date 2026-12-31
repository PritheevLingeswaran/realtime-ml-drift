# Results on data this project did not generate

All other quality numbers in this repository come from our own generator, which makes drift easy to
see. These do not.

```bash
PYTHONPATH=. python scripts/evaluate_public_data.py cards --inject
PYTHONPATH=. python scripts/evaluate_public_data.py ulb --inject
pip install python-calamine==0.12.0     # reads the Excel file of the next one
PYTHONPATH=. python scripts/evaluate_public_data.py retail --inject
PYTHONPATH=. python scripts/evaluate_fraud_model.py --unknown-kinds
PYTHONPATH=. python scripts/evaluate_fraud_model.py --reported 0.4
PYTHONPATH=. python scripts/evaluate_real_fraud.py
PYTHONPATH=. python scripts/evaluate_wikipedia.py     # collects 36 hours of edits first
PYTHONPATH=. python scripts/evaluate_weather.py --days 9     # collects past days first
```

Files are downloaded to `data/external` (not part of this repository) and checked against a known
hash. Raw results are in `artifacts/public_data`.

| Name | What it is | Used for |
| --- | --- | --- |
| `cards` | 1 million card payments with fraud labels, **simulated** by Sparkov, a generator made by others. From a copy of Kaggle `kartik2112/fraud-detection` | Fraud alerts and drift |
| `ulb` | 284,807 **real** European card payments over two days in 2013, from Université Libre de Bruxelles. No card ids. 492 are fraud | [Real fraud](#real-fraud), and false drift alarms on amounts |
| `retail` | 36,975 **real** orders of a British online shop over two years, without guests and cancellations. [UCI Online Retail II](https://doi.org/10.24432/C5CG6D) by Daqing Chen, CC BY 4.0 | False drift alarms |

There is no result for real fraud *with card ids*. The best public dataset for that, IEEE-CIS, needs a
Kaggle login and acceptance of its rules.

## Fraud alerts

Settings were chosen on January to September of `cards`. The results are for October to March, which
were looked at once, after everything was fixed. The rule in the last column flags the same number
of payments, simply the largest ones. Ranges cover three random seeds of the model.

| October to March, 0.6% fraud | Service | Largest amounts |
| --- | --- | --- |
| Payments flagged | 1.2 to 1.3% | the same |
| Precision: flagged payments that are fraud | 24 to 25% | 22% |
| Recall: frauds that are flagged | 55 to 58% | 51% |
| Average precision | 0.19 to 0.26 | 0.19 |
| Defrauded cards with at least one alert | 207 to 211 of 228 | 222 of 228 |

**The service is only slightly better than flagging large amounts, and that rule even reaches more
of the defrauded cards.** Fraud in this data is mostly about large amounts. On the months used for
choosing settings, average precision was 0.35, so part of that advantage did not carry over.

Two reasons for the modest result:
- The model never sees a fraud label. The next section shows how much labels help.
- Features describe the last day of a card. After one unusual payment, the next normal ones look
  unusual too.

This test also found a mistake. The model used to see only *earlier* payments, so an unusual amount
raised the score of the next payment instead of its own. `amount` is now a feature. On January to
September, that raised recall from about 38% to 52% at 1% of payments flagged.

## Learning from reported fraud

[The fraud model](fraud_model.md) learned from January to September and was tested on October to March.
The payments went through the service's own code in their real order: scored by the anomaly model,
stored, reported as fraud, learned from. The model type and all settings were chosen on January to
September. Then the code was committed, and the later months were run once.

| October to March, 407,051 payments, 2,224 frauds | Anomaly model | Fraud model | Fraud model, only 40% of frauds reported |
| --- | --- | --- | --- |
| Payments flagged | 1.1% | 1.2% | 1.1% |
| Precision | 28% | 44% | 45% |
| Recall | 55% | **95%** | 92% |
| Average precision | 0.22 | 0.96 | 0.94 |
| Defrauded cards with at least one alert | 208 of 230 | 229 of 230 | 228 of 230 |

The anomaly model differs a little from the table above, because here it was fitted in January instead
of October and drift alarms do not pause the threshold.

**Do not expect these numbers in real life:**
- The data is simulated. The simulator uses the same few fraud patterns all year, mostly large amounts
  late in the evening and at night in a few categories. Real fraudsters change what they do.
- The results of the anomaly model for October to March were already known when the fraud model was
  built. They were not used for it, but these months were not completely unseen.
- "Reported" here means correct and in time. Real reports have mistakes.

What happens when a kind of fraud is new? For each of the four most common categories, a model was trained
without any fraud from it. All flag 1% of payments. Recall for that category:

| Category | Anomaly model | Fraud model | Fraud model that never saw it |
| --- | --- | --- | --- |
| `shopping_net` | 68% | 99.6% | 89% |
| `grocery_pos` | 32% | 100% | 53% |
| `misc_net` | 63% | 99.7% | 93% |
| `shopping_pos` | 65% | 99.6% | 64% |

It loses a lot, though it is rarely worse than the anomaly model here. The categories still resemble each
other, so truly new fraud would be harder.

**Reasons.** For all 3,000 checked alerts of each model, giving the listed values their usual level
would have prevented the alert. An alert has two to three reasons on average.

## Real fraud

`ulb` has real fraud, confirmed by the bank. Both models learned from the first day (281 frauds) and were
tested on the second (140,021 payments, 211 frauds). Model settings are those of the service, chosen on
other data. The test was run once.

There are no card ids, so what this service normally knows about a card's history is missing. The data
has 28 numbers per payment instead, made by the bank from its own secret features. Recall when 1% of
payments are flagged, with the range that chance alone would explain (95%):

| Inputs | Largest amounts | Anomaly model | Fraud model | Fraud model, 40% of frauds reported |
| --- | --- | --- | --- | --- |
| Amount and hour only | 2% | 2% (0 to 4%) | 8% (4 to 11%) | 9% (6 to 13%) |
| With the features of the bank | | 51% (44 to 57%) | **86%** (81 to 91%) | 81% (75 to 86%) |

With the bank's features, the fraud model reaches 78% recall at 59% precision when only 0.2% are flagged.
Its average precision is 0.78, against 0.12 for the anomaly model.

What this shows:
- **Learning from reported fraud works on real fraud too**, and much better than looking for unusual payments.
- **Inputs matter more than the model.** With amount and hour alone, both models are nearly useless. Real
  fraud is not mostly about large amounts, unlike in the simulated `cards`.
- The 95% recall on simulated data is too optimistic for real life.

What it does not show: whether *this service's* features about a card's history are good enough for real
fraud. That needs real data with card ids. Two days in 2013 also say nothing about how fast fraud changes.

## Weather of the world

Does the service recognise dangerous weather? The answers are the official warnings and advisories of the National
Weather Service of the USA for wind, snow, ice, fog, heat, cold and storms. The models learned from five days (23 to
27 December 2026) at 800 random stations: 195,668 readings, 12,692 of them during a warning. They were tested on 28 to
30 December, at the same stations and at 400 others that they had never seen. Model settings are those chosen for payments.

| | Anomaly model | Strongest gusts first | Learned model |
| --- | --- | --- | --- |
| **Same stations**: 116,154 readings, 6.2% during a warning | | | |
| Average precision | 0.22 | 0.12 | **0.30** |
| Flagging 1%: precision | 26% | 32% | **61%** |
| Flagging 1%: recall | 4% | 5% | **10%** |
| Flagging 5%: precision | 21% | 24% | **34%** |
| Flagging 5%: recall | 17% | 19% | **27%** |
| **Stations never seen**: 58,182 readings, 6.9% during a warning | | | |
| Average precision | 0.26 | 0.18 | **0.31** |
| Flagging 1%: precision | 40% | 49% | **65%** |
| Flagging 1%: recall | 6% | 7% | **9%** |
| Flagging 5%: precision | 25% | 30% | **37%** |
| Flagging 5%: recall | 18% | 22% | **27%** |

- **What it learned is not tied to a place.** It does as well at stations it has never seen. They are in the USA too,
  so this says little about other climates.
- **Most readings under a warning are not flagged.** Warnings cover large areas and start hours early, so many of
  those readings are harmless. That limits every method here.
- **Eight days of one December** contain hardly any heat, hurricanes or tornadoes.
- The hour of the day is no input. In a first version with one day of data, it was the main reason for alerts: the model
  had remembered when it had been foggy. That was changed before this test was run.
- **The test was run twice.** The first time, most warnings of thunderstorms and tornadoes were missing, because they are
  shorter than the two hours between two looks at the archive. With them the learned model reaches 61% and 65% instead of
  64% and 70%. Nothing else was changed for the second run except how a visibility of 10 km or more is written.
- **Drift.** With the usual limits, "the weather has changed" was on for 75 to 100% of the time from the second day on. New
  limits were chosen on 27 to 29 December, and tested on 30 December with readings from the whole world: no false alarm.
  Five faults put into that day were noticed after 15 to 55 minutes: temperatures in Fahrenheit, wind in m/s, visibility
  in miles, half of the stations stuck at 0 °C, and fog everywhere. Seasons were not tested.
- Advisories were added before the test too, because warnings alone covered only 0.1% of the readings of one day.

## Live edits of Wikipedia

Which edits of English Wikipedia will be undone? The data is the public stream that `configs/live_wikipedia.yaml`
also follows live. The models learned from 24 hours (29 December 2026, 80,940 edits), using only what was known at
the end of them: 2,543 of the edits had been undone by then. They were tested once on the next nine hours, 30,761
edits, of which 798 (2.6%) were undone by someone else later. Model settings are those chosen for payments.

| | Anomaly model | Newest editors first | Learned model |
| --- | --- | --- | --- |
| Average precision | 0.02 | 0.17 | **0.30** |
| Flagging 1%: precision | 2% | 27% | **46%** |
| Flagging 1%: recall | 1% | 10% | **18%** |
| Flagging 5%: precision | 0.4% | 19% | **23%** |
| Flagging 5%: recall | 1% | 37% | **45%** |

- **Unusual does not mean bad.** The most unusual editors make hundreds of tidy edits an hour. The anomaly model
  flags them, and does worse than guessing.
- **A simple rule comes far.** Editors with few edits are undone more often. The learned model is clearly better,
  but most of what it uses is the experience of the editor.
- **It does not read the text.** That is where most bad edits would show, so more than half are missed.
- Undone is not the same as bad: editors also disagree. And some edits will be undone after the test ended.
- One day of learning and nine hours of testing say nothing about other days. The stream reaches back a few
  days only, so others can repeat the test but not on the same edits.

The drift checks were on nearly all the time, because a single busy editor can make a third of all edits. They
are off for this use case.

## Drift alarms

People buy other things at night than at noon. A fixed reference calls that drift, almost every day.
With `cycle: day`, each hour is compared with the same hour of the reference.

| Data | Drift alarms before | with `cycle: day` | Drift checks that were positive before | with `cycle: day` |
| --- | --- | --- | --- | --- |
| `cards`, October to March | 187 | 5 | 73% | 19% |
| `ulb`, second of two days | 12 | 6 | 97% | 4% |
| `retail`, two years | 0 | not used | 0% | not used |

The 5 alarms start on 30 November, one a week: the Christmas rush, when payments double. That is a
real change, though not a problem. "Before" for `ulb` covers both days.

For `ulb` and `retail` there was no unseen part to report on. Their results were visible while the
drift settings were chosen.

No alarms would also be the result of a detector that sees nothing. So `--inject` adds known changes
at 12 moments and counts how many are noticed. "Small drift" is the check on the longer window,
which only warns.

| Added to `cards`, October to March | Drift | Small drift |
| --- | --- | --- |
| All amounts +30% | 12 of 12 after 1000 payments | 12 of 12 after 2200 |
| All amounts +10% | 0 of 12 | 12 of 12 after 4700 |
| 3% of amounts 12 times higher | 9 of 12 after 1800 | 12 of 12 after 3600 |
| New category, 15% of payments | 12 of 12 after 400 | 12 of 12 after 600 |
| New category, 1% of payments | 0 of 12 | 12 of 12 after 4000 |

Real data is harder:
- `ulb` has a single day to learn from. A 30% rise is noticed in 6 of 11 cases, and some of the
  smaller "noticed" cases are its ordinary false alarms.
- In `retail`, the small drift warning stays on for half of the two years, because the shop really
  changes. This is why small drift does not page anyone or freeze the threshold.

## Does retraining help?

Measured on January to September, for three seeds. All amounts double at some point, for example
because of a new currency:

| After the change | Old model | Trained again on 5000 recent payments |
| --- | --- | --- |
| Average precision | 0.40 to 0.47 | 0.36 to 0.42 |
| Payments flagged at a fixed threshold | 13 to 14% | 2% |

A new model does **not** find fraud better here. What it repairs is the score scale. That is why
retraining is never automatic: `/admin/model` lets the new model score along first, shows what would
change, and leaves the decision to a person.
