"""Say in plain words why an event was flagged.

Each value is replaced by what is typical, to see whether the event would still be flagged. The
values whose replacement alone prevents the alert are the reasons. If there is none, the reasons
are the fewest values that prevent it together. This asks the model itself, so it works for every
model and cannot tell a different story than the score.
"""

from __future__ import annotations

from typing import Any, Protocol

from src.feature_engineering.featurizer import Row

MAX_REASONS = 3


class Explainable(Protocol):
    @property
    def typical(self) -> Row | None: ...
    def score_batch(self, rows: list[Row]) -> list[tuple[float, float]]: ...


def explain(
    scorer: Explainable, row: Row, threshold: float, window_seconds: float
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
            # With a typical value here. If that alone is not enough to prevent the alert, then
            # with typical values in the reasons before it as well.
            "score_without": score,
            "text": describe(name, row, typical, window_seconds),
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


def describe(name: str, row: Row, typical: Row, window_seconds: float) -> str:
    value, usual = row[name], typical[name]
    if isinstance(value, str) or isinstance(usual, str):
        return f"{name.replace('_', ' ')} is {value}"
    window = _span(window_seconds).removeprefix("1 ")
    if name == "amount":
        earlier, mean = float(row.get("cnt_5m", 0.0)), float(row.get("amt_mean_5m", 0.0))
        if earlier >= 3 and mean > 0 and value >= 2 * mean:
            return f"amount {value:,.2f} is {value / mean:.0f} times this account's average of {mean:,.2f}"
        return f"amount {value:,.2f}, usually about {usual:,.2f}"
    if name == "time_since_last":
        if value >= window_seconds:
            return f"no other event of this account in the last {window}"
        return f"{_span(value)} after the previous event, usually {_span(usual)}"
    if name == "hour":
        return f"time is between {value:02.0f}:00 and {(value + 1) % 24:02.0f}:00 UTC"
    texts = {
        "cnt_5m": ("{:.0f} earlier events", "{:.0f}"),
        "amt_sum_5m": ("{:,.2f} spent before this", "{:,.2f}"),
        "amt_mean_5m": ("average amount {:,.2f}", "{:,.2f}"),
        "amt_std_5m": ("amounts vary by {:,.2f}", "{:,.2f}"),
        "uniq_merchant_5m": ("{:.0f} different merchants", "{:.0f}"),
        "uniq_country_5m": ("{:.0f} different countries", "{:.0f}"),
        "rate_per_min": ("{:.3g} events per minute", "{:.3g}"),
    }
    if name not in texts:
        return f"{name.replace('_', ' ')} {value:g}, usually {usual:g}"
    text, usual_text = texts[name]
    return f"{text.format(value)} in the last {window}, usually {usual_text.format(usual)}"
