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
PYTHONPATH=. python scripts/evaluate_machine.py
PYTHONPATH=. python scripts/evaluate_wikipedia.py     # collects 36 hours of edits first
```

Files are downloaded to `data/external` (not part of this repository) and checked against a known
hash. Raw results are in `artifacts/public_data`.

| Name | What it is | Used for |
| --- | --- | --- |
| `cards` | 1 million card payments with fraud labels, **simulated** by Sparkov, a generator made by others. From a copy of Kaggle `kartik2112/fraud-detection` | Fraud alerts and drift |
| `ulb` | 284,807 **real** European card payments over two days in 2013, from Université Libre de Bruxelles. No card ids. 492 are fraud | [Real fraud](#real-fraud), and false drift alarms on amounts |
| `retail` | 36,975 **real** orders of a British online shop over two years, without guests and cancellations. [UCI Online Retail II](https://doi.org/10.24432/C5CG6D) by Daqing Chen, CC BY 4.0 | False drift alarms |
| `metro` | 1.5 million **real** sensor readings of one compressor on a metro train in Porto, February to August 2020, with four reported air leaks. [UCI MetroPT-3](https://archive.ics.uci.edu/dataset/791/metropt+3+dataset), CC BY 4.0 | [A machine](#a-machine) |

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

## A machine

Does the same service work for something that is not a payment? `configs/use_cases/air_compressor.yaml`
describes the sensors, and nothing else was changed: the model settings are the ones chosen for payments.
One reading per minute was used. The models learned from everything before 15 May, which includes one air
leak (1,443 readings). They were tested once on the 15 weeks after it, with three more leaks. Both flag the
same number of readings, 3%:

| 15 May to 31 August, 124,602 readings | Anomaly model | Learned model |
| --- | --- | --- |
| Precision: flagged readings that belong to a leak | 4% | 70% |
| Recall: readings during a leak that are flagged | 4% | 77% |
| Average precision | 0.07 | 0.74 |
| Days per week with a false alert | 6.5 | 0.1 |
| Leak of 29 May, 6 hours | | first alert after 30 minutes |
| Leak of 5 June, 2 days | | first alert after 51 minutes |
| Leak of 15 July, 4 hours | | **missed**, no reading flagged |

The anomaly model flags something almost every day, so its hits during a leak mean nothing.

- All four problems are air leaks. A failure of another kind would be new to the model.
- This is one machine. It says nothing about learning from one machine for another.
- "Within an hour" counts from the start that the operator reported, which may be later than the real one.

**The drift alarm was no use here.** In February and March, two months without a failure, it was on for 67% to
93% of the time with the three settings tried. One machine wanders with load, weather and wear, and there are no
others to even that out. So it is off for this use case.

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
