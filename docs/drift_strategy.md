# Drift strategy

## What we detect
We detect **signals** of drift, not “truth.” Drift is inherently ambiguous.

### Data drift (features)
- KS-test p-value vs threshold
- PSI vs threshold

We compute these between:
- **Reference window** (stable baseline distribution; built at startup)
- **Current window** (sliding buffer)

### Raw input drift (event fields)
The features above average each entity over a window. That delays sudden shifts, dilutes rare
spikes, and hides fields that are not features. `src/drift/raw_inputs.py` therefore also compares
the last 1000 raw events with a fixed reference of 2000:

| Check | Fields | Catches |
| --- | --- | --- |
| KS test | `amount` | The whole distribution moving |
| Tail ratio (beta-binomial test) | `amount` | A small share of extreme values |
| Chi-square test with a PSI minimum | `merchant_category`, `country`, `channel`, `device_type` | New categories or a changed mix |

A check fires only if the change is both statistically significant and large enough to matter.
Drift is raised after two evaluations in a row, and `drift_reasons` lists the checks behind it.

#### Daily and weekly patterns
Set `drift.raw_inputs.cycle` to `day` or `week` if traffic follows the clock. The reference is then
learned per hour (`week` also separates Saturday and Sunday), and recent events are compared only
with reference events from the same hours.

- Learning takes a full day or week, and again after `POST /admin/refresh_reference`.
- Hours are in UTC, so the change to summer time shifts the pattern by one hour.
- Hours that the reference has not seen are not judged.
- Only the raw input checks use it. The window features have no notion of time.

The default is `none`, because the demo and tests run for minutes.

#### Small drift
`drift.small_drift` runs the same checks on the last 5000 events with lower limits. It notices
smaller changes, but later, and slow natural change sets it off too. It therefore only reports
`small_drift_active` and does not freeze the threshold.

### Prediction drift (scores)
Same KS/PSI checks but applied to normalized scores, plus:

- **ADWIN** streaming detector for fast mean-shift detection

## What we do when drift is detected
- Emit `drift_active=1` metrics
- Include drift state in alert payloads
- **Freeze threshold adaptation** while drift is active (guardrail)

If the change is permanent, drift stays active and the threshold stays frozen until someone reviews
it and calls `POST /admin/refresh_reference`.

## What we do NOT do automatically
- No automatic retraining.
- No automatic reference refresh by default.

Those are operational decisions requiring human review, rollback plans, and post-incident analysis.

## Replacing the model
There are two kinds. The anomaly model learns what is usual, without labels. The fraud model learns
from events that people reported as fraud, see [`fraud_model.md`](fraud_model.md).

A new model is not automatically better: in [our test](evaluation_public_data.md#does-retraining-help)
it did not find fraud better, and recent traffic may contain the very attack we want to catch. So it
happens in steps, and a person decides:

1. `POST /admin/model/train` trains a shadow model on the last 5000 scored events, or with
   `?kind=fraud` on the feedback so far. It scores every event from then on, but its scores are not
   used.
2. `GET /admin/model` shows how many alerts each model gives and lists events that only one of them
   flags. Look some of them up.
3. `POST /admin/model/promote` switches, once both have scored 2000 events. The threshold is set for
   the scores of the new model, and stored scores are recomputed so that the switch does not look
   like drift. The old model scores along from now on.
4. `POST /admin/model/promote` again goes back. `POST /admin/model/discard` drops the shadow model.

Promoting does not accept new traffic as normal. That is still `POST /admin/refresh_reference`.

## Reality check (mandatory)
- Drift cannot be “solved,” only detected/managed.
- Detectors have false positives and false negatives.
- Automatic adaptation can hide real incidents if misused.
- Human review is required before retraining decisions.
