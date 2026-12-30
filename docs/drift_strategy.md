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
- No automatic retraining by default.
- No automatic reference refresh by default.

Those are operational decisions requiring human review, rollback plans, and post-incident analysis.

## Reality check (mandatory)
- Drift cannot be “solved,” only detected/managed.
- Detectors have false positives and false negatives.
- Automatic adaptation can hide real incidents if misused.
- Human review is required before retraining decisions.
