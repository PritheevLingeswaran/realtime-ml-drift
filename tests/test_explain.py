from __future__ import annotations

from src.feature_engineering.featurizer import Row
from src.models.explain import describe, explain, summary

TYPICAL: Row = {"amount": 40.0, "cnt_5m": 2.0, "hour": 12.0, "merchant_category": "food"}


class Model:
    """Raw score: 6 for a large amount, 3 for many events, 3 for games. Score: a tenth of it."""

    typical: Row | None = TYPICAL

    def score_batch(self, rows: list[Row]) -> list[tuple[float, float]]:
        raws = [
            6.0 * (r["amount"] > 100)  # type: ignore[operator]
            + 3.0 * (r["cnt_5m"] > 5)  # type: ignore[operator]
            + 3.0 * (r["merchant_category"] == "games")
            for r in rows
        ]
        return [(min(1.0, raw / 10.0), raw) for raw in raws]


def _explain(threshold: float, **values: float | str) -> list[dict]:
    return explain(Model(), {**TYPICAL, **values}, threshold, 300.0)


def test_every_value_that_alone_prevents_the_alert_is_named() -> None:
    reasons = _explain(0.85, amount=500.0, cnt_5m=9.0, hour=3.0)
    assert [(r["feature"], r["score_without"]) for r in reasons] == [("amount", 0.3), ("cnt_5m", 0.6)]
    assert (reasons[0]["value"], reasons[0]["typical"]) == (500.0, 40.0)


def test_values_that_only_prevent_it_together_are_all_named() -> None:
    reasons = _explain(0.25, amount=500.0, cnt_5m=9.0, hour=3.0, merchant_category="games")
    assert [r["feature"] for r in reasons] == ["amount", "cnt_5m", "merchant_category"]
    # The score is capped at 1.0, so only the raw score shows that the amount matters most.
    assert [r["score_without"] for r in reasons] == [0.6, 0.3, 0.0]


def test_no_reason_is_invented() -> None:
    # The hour is not typical, but this model does not care about it.
    assert _explain(0.0, hour=3.0) == []
    assert _explain(0.0) == []
    assert summary([]) == "unusual combination of values"
    model = Model()
    model.typical = None  # Not trained yet.
    assert explain(model, TYPICAL, 0.0, 300.0) == []


def test_sentences_are_readable() -> None:
    row: Row = {"amount": 500.0, "cnt_5m": 4.0, "amt_mean_5m": 40.0, "uniq_merchant_5m": 7.0,
                "time_since_last": 3.0, "hour": 23.0, "channel": "web", "rate_per_min": 0.8}  # fmt: skip
    usual: Row = {"amount": 45.0, "cnt_5m": 1.0, "amt_mean_5m": 30.0, "uniq_merchant_5m": 2.0,
                  "time_since_last": 7200.0, "hour": 12.0, "channel": "pos", "rate_per_min": 0.2}  # fmt: skip

    def text(name: str, window: float = 300.0, **values: float) -> str:
        return describe(name, {**row, **values}, usual, window)

    assert text("amount") == "amount 500.00 is 12 times this account's average of 40.00"
    # Two earlier payments are too few to call something an average.
    assert text("amount", cnt_5m=2.0) == "amount 500.00, usually about 45.00"
    assert text("amount", amount=0.0) == "amount 0.00, usually about 45.00"
    assert text("uniq_merchant_5m") == "7 different merchants in the last 5 minutes, usually 2"
    assert text("uniq_merchant_5m", 86400) == "7 different merchants in the last day, usually 2"
    assert text("time_since_last") == "3 seconds after the previous event, usually 2 hours"
    assert text("time_since_last", time_since_last=300.0) == "no other event of this account in the last 5 minutes"
    assert text("hour") == "time is between 23:00 and 00:00 UTC"
    assert text("channel") == "channel is web"
