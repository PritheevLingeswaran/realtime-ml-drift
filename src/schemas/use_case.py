"""What one event is: its fields, and the words for it. Read from configs/use_cases.

The service itself knows nothing about weather, Wikipedia or payments. Features, models, drift checks,
alert reasons and the dashboard are all built from this description.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, create_model, model_validator

from src.schemas.event_schema import BaseEvent, Identifier, Label

# Larger values would lose their decimals in the running sums of a window.
LARGEST = 1e12
FieldName = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")]
Text = Annotated[str, Field(min_length=1, max_length=80)]


class _Part(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Words(_Part):
    event: Text
    events: Text
    entity: Text
    entities: Text
    # What people report, such as fraud. In the API, "fraud" stands for this in every use case.
    problem: Text
    problems: Text
    # The two answers to an alert.
    confirm: Text
    deny: Text


class NumberExample(_Part):
    """For the synthetic test stream only."""

    typical: float
    spread: Annotated[float, Field(ge=0)]
    # skewed: a few values are much higher than most, like amounts. bell: both sides alike.
    shape: Literal["skewed", "bell"] = "skewed"


class NumberField(_Part):
    label: Text
    plural: Text
    unit: Annotated[str, Field(max_length=20)] = ""
    decimals: Annotated[int, Field(ge=0, le=6)] = 2
    min: Annotated[float, Field(ge=-LARGEST, le=LARGEST)] = -LARGEST
    max: Annotated[float, Field(ge=-LARGEST, le=LARGEST)] = LARGEST
    # What to follow per entity: the total, the average, the variation, and how far the value is from
    # the entity's own average. A total makes sense for money, but not for a temperature.
    follow: list[Literal["sum", "mean", "std", "change"]] = ["sum", "mean", "std"]
    # Suggested where the dashboard asks for a value.
    typical: float | None = None
    example: NumberExample | None = None

    def text(self, value: float, *, average: bool = False) -> str:
        # The average of whole numbers is rarely a whole number.
        decimals = max(1, self.decimals) if average else self.decimals
        value = round(value, decimals) + 0.0  # Without this, -0.3 would become "-0".
        return f"{value:,.{decimals}f}{' ' if self.unit else ''}{self.unit}"


class CategoryField(_Part):
    label: Text
    plural: Text
    # Any other value is refused. Leave it out to accept every value.
    values: Annotated[list[Label], Field(min_length=1)] | None = None
    # Used when an event does not have the field. Without it the field is required.
    default: Label | None = None
    # Also follow how many different ones each entity uses.
    count_different: bool = False
    # Shown in bold next to an alert, unless it has the first of its values, such as "none".
    highlight: bool = False
    examples: list[Label] | None = None

    @model_validator(mode="after")
    def _default_is_allowed(self) -> CategoryField:
        if self.values and self.default is not None and self.default not in self.values:
            raise ValueError("default must be one of values")
        if self.highlight and not self.values:
            raise ValueError("highlight needs values, and the first one means that there is nothing to show")
        return self


class IdField(_Part):
    label: Text
    plural: Text
    example_count: Annotated[int, Field(gt=0)] | None = None


_TAKEN = {"event_id", "ts", "entity_id", "learn", "drift_tag", "hour", "count", "time_since_last", "rate_per_min"}


class UseCase(_Part):
    words: Words
    # Where a person can look at an event, for the dashboard. {event_id} is filled in.
    link: Annotated[str, Field(pattern=r"^https://[^\s{}]+\{event_id\}[^\s{}]*$")] | None = None
    numbers: dict[FieldName, NumberField] = {}
    categories: dict[FieldName, CategoryField] = {}
    ids: dict[FieldName, IdField] = {}
    # Whether the learned model may use the hour of the day (UTC). Useful if problems follow the clock.
    # Not if events come from all time zones, or if there is only a day or two to learn from.
    use_hour: bool = True

    @model_validator(mode="after")
    def _names_are_clear(self) -> UseCase:
        fields = [*self.numbers, *self.categories, *self.ids]
        if not fields:
            raise ValueError("an event needs at least one number, category or id")
        names = [*fields, *self.features[len(self.numbers) :]]
        twice = sorted({n for n in names if names.count(n) > 1} | (_TAKEN & set(fields)))
        if twice:
            raise ValueError(f"these names are used twice or have a fixed meaning: {', '.join(twice)}")
        return self

    @property
    def counted(self) -> list[str]:
        """Fields of which the number of different values per entity is followed."""
        return [*self.ids, *(name for name, c in self.categories.items() if c.count_different)]

    @property
    def features(self) -> list[str]:
        """Everything the anomaly model can use. The order matters, because it changes the model."""
        return [
            *self.numbers,  # of the event itself; all others describe earlier events
            "count",
            *(f"{n}_{part}" for n, number in self.numbers.items() for part in number.follow),
            *(f"unique_{n}" for n in self.counted),
            "time_since_last",
            "rate_per_min",
        ]

    @property
    def has_examples(self) -> bool:
        return (
            all(n.example for n in self.numbers.values())
            and all(c.examples or c.values for c in self.categories.values())
            and all(i.example_count for i in self.ids.values())
        )

    def event_model(self) -> type[BaseEvent]:
        """The class that checks incoming events."""
        fields: dict[str, Any] = {}
        for name, number in self.numbers.items():
            # Infinity or huge values would corrupt the running sums of the window.
            limits = Field(ge=number.min, le=number.max, allow_inf_nan=False)
            fields[name] = (Annotated[float, limits], ...)
        for name, category in self.categories.items():
            kind = Literal[tuple(category.values)] if category.values else Label
            fields[name] = (kind, ... if category.default is None else category.default)
        for name in self.ids:
            fields[name] = (Identifier, ...)
        return create_model("Event", __base__=BaseEvent, **fields)
