# Results on data this project did not generate

All other quality numbers in this repository come from our own generator, which makes drift easy to
see. These do not.

```bash
PYTHONPATH=. python scripts/evaluate_public_data.py cards --inject
PYTHONPATH=. python scripts/evaluate_public_data.py ulb --inject
pip install python-calamine==0.12.0     # reads the Excel file of the next one
PYTHONPATH=. python scripts/evaluate_public_data.py retail --inject
```

Files are downloaded to `data/external` (not part of this repository) and checked against a known
hash. Raw results are in `artifacts/public_data`.

| Name | What it is | Used for |
| --- | --- | --- |
| `cards` | 1 million card payments with fraud labels, **simulated** by Sparkov, a generator made by others. From a copy of Kaggle `kartik2112/fraud-detection` | Fraud alerts and drift |
| `ulb` | 284,807 **real** European card payments over two days in 2013, from Université Libre de Bruxelles. No card ids | False drift alarms on amounts |
| `retail` | 36,975 **real** orders of a British online shop over two years, without guests and cancellations. [UCI Online Retail II](https://doi.org/10.24432/C5CG6D) by Daqing Chen, CC BY 4.0 | False drift alarms |

There is no result for real fraud with card ids. The best public dataset for that, IEEE-CIS, needs a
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
- The model never sees a fraud label. With labels, a supervised model should be tried first.
- Features describe the last day of a card. After one unusual payment, the next normal ones look
  unusual too.

This test also found a mistake. The model used to see only *earlier* payments, so an unusual amount
raised the score of the next payment instead of its own. `amount` is now a feature. On January to
September, that raised recall from about 38% to 52% at 1% of payments flagged.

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
