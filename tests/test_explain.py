from __future__ import annotations

from src.feature_engineering.featurizer import Row
from src.models.explain import describe, explain, summary, value_text
from src.schemas.use_case import UseCase
from src.utils.config import load_yaml

TYPICAL: Row = {"amount": 40.0, "count": 2.0, "hour": 12.0, "merchant_category": "food"}

PAYMENTS = UseCase.model_validate(load_yaml("configs/use_cases/payments.yaml")["events"])
MACHINES = UseCase.model_validate(load_yaml("tests/use_cases/machines.yaml")["events"])


class Model:
    """Raw score: 6 for a large amount, 3 for many events, 3 for games. Score: a tenth of it."""

    typical: Row | None = TYPICAL

    def score_batch(self, rows: list[Row]) -> list[tuple[float, float]]:
        raws = [
            6.0 * (r["amount"] > 100)  # type: ignore[operator]
            + 3.0 * (r["count"] > 5)  # type: ignore[operator]
            + 3.0 * (r["merchant_category"] == "games")
            for r in rows
        ]
        return [(min(1.0, raw / 10.0), raw) for raw in raws]


def _explain(threshold: float, **values: float | str) -> list[dict]:
    return explain(Model(), {**TYPICAL, **values}, threshold, 300.0, PAYMENTS)


def test_every_value_that_alone_prevents_the_alert_is_named() -> None:
    reasons = _explain(0.85, amount=500.0, count=9.0, hour=3.0)
    assert [(r["feature"], r["score_without"]) for r in reasons] == [("amount", 0.3), ("count", 0.6)]
    assert (reasons[0]["value"], reasons[0]["typical"]) == (500.0, 40.0)


def test_values_that_only_prevent_it_together_are_all_named() -> None:
    reasons = _explain(0.25, amount=500.0, count=9.0, hour=3.0, merchant_category="games")
    assert [r["feature"] for r in reasons] == ["amount", "count", "merchant_category"]
    # The score is capped at 1.0, so only the raw score shows that the amount matters most.
    assert [r["score_without"] for r in reasons] == [0.6, 0.3, 0.0]


def test_no_reason_is_invented() -> None:
    # The hour is not typical, but this model does not care about it.
    assert _explain(0.0, hour=3.0) == []
    assert _explain(0.0) == []
    assert summary([]) == "unusual combination of values"
    model = Model()
    model.typical = None  # Not trained yet.
    assert explain(model, TYPICAL, 0.0, 300.0, PAYMENTS) == []


def test_sentences_are_readable() -> None:
    row: Row = {"amount": 500.0, "count": 4.0, "amount_mean": 40.0, "unique_merchant_id": 7.0,
                "time_since_last": 3.0, "hour": 23.0, "channel": "web", "rate_per_min": 0.8}  # fmt: skip
    usual: Row = {"amount": 45.0, "count": 1.0, "amount_mean": 30.0, "unique_merchant_id": 2.0,
                  "time_since_last": 7200.0, "hour": 12.0, "channel": "pos", "rate_per_min": 0.2}  # fmt: skip

    def text(name: str, window: float = 300.0, **values: float) -> str:
        return describe(name, {**row, **values}, usual, window, PAYMENTS)

    assert text("amount") == "amount 500.00 is 12 times this account's average of 40.00"
    # Two earlier payments are too few to call something an average.
    assert text("amount", count=2.0) == "amount 500.00, usually about 45.00"
    assert text("amount", amount=0.0) == "amount 0.00, usually about 45.00"
    assert text("unique_merchant_id") == "7 different merchants in the last 5 minutes, usually 2"
    assert text("unique_merchant_id", 86400) == "7 different merchants in the last day, usually 2"
    assert text("time_since_last") == "3 seconds after the previous payment, usually 2 hours"
    assert text("time_since_last", time_since_last=300.0) == "no other payment of this account in the last 5 minutes"
    assert text("hour") == "time is between 23:00 and 00:00 UTC"
    assert text("channel") == "channel is web"
    assert text("count") == "4 earlier payments in the last 5 minutes, usually 1"
    assert text("count", count=1.0).startswith("1 earlier payment in")


def test_sentences_use_the_words_of_the_use_case() -> None:
    usual: Row = {"temperature": 65.0, "temperature_change": 0.0, "vibration_std": 0.2, "rate_per_min": 1.0}

    def text(name: str, value: float) -> str:
        return describe(name, {name: value}, usual, 3600.0, MACHINES)

    assert text("temperature", 91.26) == "temperature 91.3 °C, usually about 65.0 °C"
    assert text("temperature_change", 12.0) == "temperature is 12.0 °C above this machine's average"
    assert text("temperature_change", -3.0) == "temperature is 3.0 °C below this machine's average"
    assert text("vibration_std", 1.5) == "vibration values vary by 1.50 mm/s in the last hour, usually 0.20 mm/s"
    assert text("rate_per_min", 9.0) == "9 readings per minute in the last hour, usually 1"
    assert value_text("temperature_mean", 65.04, MACHINES) == "65.0 °C"
    assert value_text("mode", "idle", MACHINES) == "idle"
    logins = UseCase.model_validate(load_yaml("tests/use_cases/logins.yaml")["events"])
    row: Row = {"failed_attempts": 4.0, "failed_attempts_mean": 1.5, "count": 5.0}
    sentence = describe("failed_attempts", row, {"failed_attempts": 0.0}, 3600.0, logins)
    assert sentence == "failed attempts 4 is 3 times this user's average of 1.5"


def test_no_multiples_of_degrees() -> None:
    row = {"temperature": 4.0, "temperature_mean": 1.0, "wind": 40.0, "wind_mean": 10.0, "count": 20.0}
    usual = {"temperature": 0.0, "wind": 10.0}
    weather = UseCase.model_validate(load_yaml("configs/use_cases/weather.yaml")["events"])
    assert describe("temperature", row, usual, 86400, weather) == "temperature 4 °C, usually about 0 °C"
    assert describe("wind", row, usual, 86400, weather) == "wind 40 km/h is 4 times this station's average of 10.0 km/h"
