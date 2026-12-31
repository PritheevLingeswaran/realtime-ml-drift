"""Say in plain words why an event was flagged.

Each value is replaced by what is typical, to see whether the event would still be flagged. The
values whose replacement alone prevents the alert are the reasons. If there is none, the reasons
are the fewest values that prevent it together. This asks the model itself, so it works for every
model and cannot tell a different story than the score.
"""

from __future__ import annotations

from typing import Any, Protocol

from src.feature_engineering.featurizer import Row
from src.schemas.use_case import UseCase

MAX_REASONS = 3


class Explainable(Protocol):
    @property
    def typical(self) -> Row | None: ...
    def score_batch(self, rows: list[Row]) -> list[tuple[float, float]]: ...


def explain(
    scorer: Explainable, row: Row, threshold: float, window_seconds: float, case: UseCase
) -> list[dict[str, Any]]:
    """The reasons, most important first."""
    typical = scorer.typical
    if typical is None:
        return []

    def without_each(current: Row) -> list[tuple[float, float, str]]:
        """(raw score, score, name) for each value that could be replaced, lowest first."""
        names = [n for n, usual in typical.items() if current[n] != usual]
        if not names:
            return []
        scored = scorer.score_batch([{**current, n: typical[n]} for n in names])
        # Raw scores decide the order, because scores near 1.0 can round to the same number.
        return sorted((raw, score, n) for (score, raw), n in zip(scored, names, strict=True))

    options = without_each(row)
    chosen = [(n, score) for _, score, n in options if score < threshold][:MAX_REASONS]
    if not chosen:
        current = dict(row)
        [(_, raw)] = scorer.score_batch([row])
        while options and options[0][0] < raw and len(chosen) < MAX_REASONS:
            raw, score, name = options[0]
            chosen.append((name, score))
            if score < threshold:
                break
            current[name] = typical[name]
            options = without_each(current)
    return [
        {
            "feature": name,
            "value": row[name],
            "typical": typical[name],
            "value_text": value_text(name, row[name], case),
            "typical_text": value_text(name, typical[name], case),
            # With a typical value here. If that alone is not enough to prevent the alert, then
            # with typical values in the reasons before it as well.
            "score_without": score,
            "text": describe(name, row, typical, window_seconds, case),
        }
        for name, score in chosen
    ]


def summary(reasons: list[dict[str, Any]]) -> str:
    return "; ".join(r["text"] for r in reasons) or "unusual combination of values"


def _span(seconds: float) -> str:
    for unit, length in (("day", 86400), ("hour", 3600), ("minute", 60)):
        if seconds >= 2 * length or seconds == length:
            n = round(seconds / length)
            return f"{n} {unit}{'' if n == 1 else 's'}"
    n = round(seconds)
    return f"{n} second{'' if n == 1 else 's'}"


def describe(name: str, row: Row, typical: Row, window_seconds: float, case: UseCase) -> str:
    """A short sentence about one value. `case` gives the words and units."""
    words = case.words
    value, usual = row[name], typical[name]
    if name in case.categories or isinstance(value, str) or isinstance(usual, str):
        label = case.categories[name].label if name in case.categories else name.replace("_", " ")
        return f"{label} is {value}"
    window = _span(window_seconds).removeprefix("1 ")
    if name in case.numbers:
        number = case.numbers[name]
        earlier, mean = float(row.get("count", 0.0)), float(row.get(f"{name}_mean", 0.0))
        # "4 times" makes no sense for numbers that do not start at zero: 4 °C is not twice as warm as 2 °C.
        if number.min >= 0 and earlier >= 3 and mean > 0 and value >= 2 * mean:
            times = f"{value / mean:.0f} times this {words.entity}'s average of {number.text(mean, average=True)}"
            return f"{number.label} {number.text(value)} is {times}"
        return f"{number.label} {number.text(value)}, usually about {number.text(usual)}"
    if name == "time_since_last":
        if value >= window_seconds:
            return f"no other {words.event} of this {words.entity} in the last {window}"
        return f"{_span(value)} after the previous {words.event}, usually {_span(usual)}"
    if name == "hour":
        return f"time is between {value:02.0f}:00 and {(value + 1) % 24:02.0f}:00 UTC"
    if name == "count":
        noun = words.event if value == 1 else words.events
        return f"{value:.0f} earlier {noun} in the last {window}, usually {usual:.0f}"
    if name == "rate_per_min":
        return f"{value:.3g} {words.events} per minute in the last {window}, usually {usual:.3g}"
    for field in case.counted:
        if name == f"unique_{field}":
            described = case.ids.get(field) or case.categories[field]
            noun = described.label if value == 1 else described.plural
            return f"{value:.0f} different {noun} in the last {window}, usually {usual:.0f}"
    for field, number in case.numbers.items():
        if name == f"{field}_change":
            side = "above" if value > 0 else "below"
            return f"{number.label} is {number.text(abs(value), average=True)} {side} this {words.entity}'s average"
        sentence = {
            f"{field}_sum": f"{number.label} adds up to {number.text(value)}",
            f"{field}_mean": f"average {number.label} {number.text(value, average=True)}",
            f"{field}_std": f"{number.plural} vary by {number.text(value, average=True)}",
        }.get(name)
        if sentence:
            usually = number.text(usual, average=not name.endswith("_sum"))
            return f"{sentence} in the last {window}, usually {usually}"
    return f"{name.replace('_', ' ')} {value:g}, usually {usual:g}"


def value_text(name: str, value: float | str, case: UseCase) -> str:
    if isinstance(value, str):
        return value
    if name == "time_since_last":
        return _span(value)
    for field, number in case.numbers.items():
        if name in (field, f"{field}_sum"):
            return number.text(value)
        if name in (f"{field}_mean", f"{field}_std", f"{field}_change"):
            return number.text(value, average=True)
    return f"{value:,.0f}" if value == int(value) else f"{value:.3g}"
