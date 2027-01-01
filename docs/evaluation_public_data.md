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
PYTHONPATH=. python scripts/evaluate_wikipedia.py     # collects 36 hours of edits first, about 13 GB
PYTHONPATH=. python scripts/evaluate_weather.py --days 9     # collects past days first
PYTHONPATH=. python scripts/evaluate_weather_abroad.py       # the script says what to collect first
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

The weather in December and the Wikipedia Thursday were run again after bugs were fixed. The other tests were run once.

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
Weather Service of the USA for wind, snow, ice, fog, heat, cold and storms. Model settings are those chosen for payments.

**In short:** learning from warnings is better than a simple rule in most periods in the USA, in summer and in winter. How many
alerts are right depends above all on how much dangerous weather there is: from 4% to 65% in these tests. In Canada, in Europe and during
a hurricane, the model is not better than the simple rule.

Weather comes in regions, so a single random choice of stations can be lucky or unlucky. All numbers here are averages of
five choices, with the lowest and the highest in brackets. They are the share of right alerts when flagging the 1% of which each is
most sure. "Right" means that there was an official warning.

### In the USA

The models learned from five days at 800 stations and were tested on the next three days.

| Tested on | During a warning | Strongest gusts first | Anomaly model | Learned model |
| --- | ---: | ---: | ---: | ---: |
| 28 to 30 December 2026, same stations | 6.7% | 39% (32-45) | 31% (26-38) | **60%** (49-67) |
| 28 to 30 December 2026, 400 other stations | 7.0% | 34% (25-49) | 25% (9-40) | **62%** (52-74) |
| 16 to 18 July 2026, same stations | 4.0% | 10% (8-11) | 7% (6-8) | **29%** (16-36) |
| 16 to 18 July 2026, 400 other stations | 3.6% | 9% (6-12) | 7% (5-10) | **23%** (17-31) |
| July, with the model that learned in December | 3.6% | 9% (6-12) | | 10% (6-17) |
| 26 to 28 September 2024, Hurricane Helene, same stations | 8.2% | 72% (68-78) | **73%** (66-81) | 65% (52-72) |
| 26 to 28 September 2024, Hurricane Helene, 400 other stations | 8.8% | 66% (56-74) | **70%** (63-76) | 53% (36-72) |
| Hurricane Helene, with the model that learned in December | 8.8% | 66% (56-74) | | **71%** (58-85) |

- **What the model has seen matters.** In July, a model from December is no better than the simple rule.
- **In the hurricane, the learned model was not the best.** More alerts of the anomaly model, and of flagging the strongest gusts, were right.
  The five days before had few warnings (1.7% of the readings), so there was little to learn from. That is a likely reason, not a proven
  one: the model of a stormier week in December did much better.
- **April and October are missing.** The archive limits how much one address may ask, so those downloads were given up.
- **What it learned is not tied to a place.** In December it does as well at stations it has never seen.
- **Most readings under a warning are not flagged:** it finds 6 to 9% of them. Warnings cover large areas and start hours early,
  so many of those readings are harmless. That limits every method here.

### In Canada and Europe

The official warnings came from Environment and Climate Change Canada and from EUMETNET - MeteoAlarm, for the same kinds of weather.
All stations in the test were new to the models. `scripts/evaluate_weather_abroad.py` has the details.

| Tested on, in December 2026 | During a warning | Strongest gusts first | Anomaly model | Learned in the USA | Learned in the USA and Canada |
| --- | ---: | ---: | ---: | ---: | ---: |
| USA, 10 to 12 | 1.2% | **10%** (6-16) | 6% (0-14) | 4% (1-9) | 2% (0-4) |
| USA, 18 to 20 | 0.6% | 3% (0-7) | 4% (0-10) | **9%** (1-18) | 9% (2-17) |
| USA, 26 to 28 | 2.5% | 46% (40-54) | 47% (35-61) | **53%** (45-69) | 50% (43-63) |
| USA, 29 to 31 | 6.2% | 11% (4-14) | 3% (0-4) | **31%** (26-34) | 30% (26-34) |
| *USA, all four* | | *18%* | *15%* | ***25%*** | *23%* |
| Canada, 10 to 12 | 7.0% | 40% (14-61) | **60%** (56-70) | 21% (3-54) | 38% (24-62) |
| Canada, 18 to 20 | 2.2% | **20%** (1-33) | 19% (4-37) | 10% (1-22) | 10% (3-18) |
| Canada, 26 to 28 | 2.9% | **27%** (4-49) | 26% (15-49) | 17% (11-26) | 13% (3-22) |
| Canada, 29 to 31 | 7.8% | 50% (39-60) | 49% (41-56) | 49% (31-71) | 50% (23-86) |
| *Canada, all four* | | *35%* | ***39%*** | *24%* | *28%* |
| Europe, 29 to 31 | 6.2% | 20% (14-27) | 9% (4-14) | 20% (13-29) | 16% (8-28) |

- **Warnings of other countries are not used by the service.** The rule was fixed before the last two periods were tested: Canada
  is added only if it helps there over all periods and does no harm in the USA. It does not beat the simple rule.
- **A first look was misleading.** With one period and one choice of stations, the model seemed to be right for 81% of its alerts in Canada.
- **Europe:** under a warning of wind, the average station had gusts of only 26 km/h. Warnings often cover large regions, and a
  station at an airport measures little of it. Learning from one day of European warnings did not help either (11%).
- MeteoAlarm had warnings of the last five days, but not those that were cancelled or replaced. So some are missing.

### More about these tests

- The hour of the day is no input. In a first version with one day of data, it was the main reason for alerts: the model
  had remembered when it had been foggy. That was changed before this test was run.
- **The December test in the USA was run three times.** The first time, most warnings of thunderstorms and tornadoes were missing, because
  they are shorter than the two hours between two looks at the archive. The third time, five choices of stations were averaged
  instead of one, which had given 61% and 65%.
- **Drift.** With the usual limits, "the weather has changed" was on for 75 to 100% of the time from the second day on. New
  limits were chosen on 27 to 29 December, and tested on 30 December with readings from the whole world: no false alarm.
  Five faults put into that day were noticed after 15 to 55 minutes: temperatures in Fahrenheit, wind in m/s, visibility
  in miles, half of the stations stuck at 0 °C, and fog everywhere. Drift over seasons was not tested.
- Advisories were added before the test too, because warnings alone covered only 0.1% of the readings of one day.

## Live edits of Wikipedia

Which edits of English Wikipedia will be undone? The data is the public streams that `configs/live_wikipedia.yaml`
also follows live. There are two tests. In each, the models learned from 24 hours, using only what was known at the end
of them, and were tested on the next ten hours. Edits that were undone within 20 seconds are left out, because the service
has not scored them by then. Inputs were chosen on 29 and 30 December, and some
warning signs were added after seeing Thursday. Model settings are those chosen for payments.

| | Anomaly model | Newest editors first | Wikipedia's own risk score | Learned, without the text | Learned model |
| --- | --- | --- | --- | --- | --- |
| **Thursday, 31 December 2026**: 36,821 edits, 976 undone later | | | | | |
| Average precision | 0.02 | 0.17 | 0.20 | 0.25 | **0.31** |
| Flagging 1%: precision | 3% | 26% | 30% | 40% | **51%** |
| Flagging 1%: recall | 1% | 10% | 11% | 15% | **19%** |
| Flagging 5%: precision | 1% | 20% | 22% | 24% | **24%** |
| Flagging 5%: recall | 1% | 37% | 40% | 45% | **46%** |
| Flagging 1%, each editor once: precision | | 16% | | 33% | **38%** |
| **Sunday, 27 December 2026**: 32,431 edits, 1,157 undone later | | | | | |
| Average precision | 0.04 | 0.15 | 0.16 | 0.21 | **0.23** |
| Flagging 1%: precision | 4% | 11% | 20% | 35% | **42%** |
| Flagging 1%: recall | 1% | 3% | 5% | 10% | **12%** |
| Flagging 5%: precision | 8% | 19% | 19% | 22% | **23%** |
| Flagging 5%: recall | 11% | 26% | 27% | 31% | **32%** |
| Flagging 1%, each editor once: precision | | 14% | | 27% | **35%** |

- **The order is the same on both days, the level is not.** Sunday was looked at once, after everything was fixed, and is the
  more honest guess for a new day. Quality also changes a lot from hour to hour.
- **Knowing what happened to the text probably helps.** The last two columns differ only in that: words, sentences and
  sources added or removed, and the warning signs of Wikipedia's own filters. The gain at 1% is 3 to 23 points on
  Thursday, and -1 to 12 on Sunday, depending on which editors happen to be there (95% range).
- **A few people weigh a lot.** Some have dozens of edits undone at once. That is why there is a row in which each editor
  counts only once.
- **A warning sign alone is not enough.** 20% and 26% of the edits with any sign were undone.
- **Wikipedia's own score** ([language-agnostic revert risk](https://meta.wikimedia.org/wiki/Machine_learning_models/Production/Language-agnostic_revert_risk))
  has a harder task: one model for all languages, not trained on the day before. It does not rate every edit, so it is
  compared on those that it does. The service does not use it.
- **Unusual does not mean bad.** The most unusual editors make hundreds of tidy edits an hour. The anomaly model
  flags them, and does hardly better than guessing, or worse.
- **The public website uses a smaller model**, without the number of words and sources and without what happened to the text.
  Flagging 1%, its precision is 39% on Thursday and 40% on Sunday.
- **It does not check facts**, and undone is not the same as bad: editors also disagree. Most undone edits are still missed.
- The tag `mw-reverted` says that an edit was undone. It is never used, and neither is any tag that came more than 20 seconds
  after the edit. That someone wrote on a phone is left out too: it is no reason to suspect anyone. The
  hour of the day too, because after one day the model would only remember when there were many bad edits.
- **An earlier version of this page said 66% for Thursday.** That counted edits which had already been undone before the
  service could flag them. Thursday was also used several times while mistakes were fixed.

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
