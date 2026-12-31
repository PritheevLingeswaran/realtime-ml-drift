"""The service works for any kind of event, not only for payments."""

from __future__ import annotations

import asyncio
import json
import re
import textwrap
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from src.api.app import create_app
from src.schemas.event_schema import Event
from src.schemas.use_case import CategoryField, UseCase
from src.streaming.runner import ServiceState, _build_source, build_state, process_events_batch
from src.streaming.state_store import build_snapshot_payload, restore_snapshot_payload
from src.utils.config import load_config, load_yaml
from src.utils.config_schema import ConfigError

OWN = Path(__file__).parent / "use_cases"  # Not shipped, but the service has to work with them too.
ALL = sorted(str(p) for folder in (Path("configs/use_cases"), OWN) for p in folder.glob("*.yaml"))
LOGINS, MACHINES = str(OWN / "logins.yaml"), str(OWN / "machines.yaml")
SETTINGS: dict[str, Any] = {
    "feature_engineering": {"window_seconds": 60},
    "model": {"warmup_events": 500, "isolation_forest": {"n_estimators": 50}},
    "shadow_model": {"train_events": 800, "min_shadow_events": 400, "comparison_events": 600},
    "feedback": {"label_delay_seconds": 0, "min_frauds": 40},
    "api": {"start_background_stream": False},
    "security": {"admin_api_key": "test-key"},
    "state": {"snapshot": {"enabled": False}},
}
ADMIN = {"x-api-key": "test-key"}


def _config(tmp_path: Path, **more: Any) -> str:
    path = tmp_path / "config.yaml"
    path.write_text(json.dumps({**SETTINGS, **more}), encoding="utf-8")
    return str(path)


def _case(name: str) -> UseCase:
    path = name if name.endswith(".yaml") else f"configs/use_cases/{name}.yaml"
    return UseCase.model_validate(load_yaml(path)["events"])


def _run(state: ServiceState, events: list) -> list[dict]:
    out = []
    for i in range(0, len(events), 100):
        out += asyncio.run(process_events_batch(state, events[i : i + 100], source="api"))
    return out


def test_payments_have_the_same_inputs_as_ever() -> None:
    # Another order would give another model, and published results would no longer hold.
    assert _case("payments").features == [
        "amount", "count", "amount_sum", "amount_mean", "amount_std",
        "unique_merchant_id", "unique_country", "time_since_last", "rate_per_min",
    ]  # fmt: skip
    model = _case("payments").event_model()
    good = {
        "event_id": "1", "ts": 1.0, "entity_id": "a", "amount": 5.0, "merchant_id": "m",
        "merchant_category": "food", "country": "US", "channel": "web",
    }  # fmt: skip
    assert model(**good).model_dump() == Event(**good).model_dump()
    bad: list[dict[str, Any]] = [
        {"amount": -1.0}, {"amount": float("inf")}, {"amount": 1e13}, {"channel": "fax"},
        {"country": ""}, {"merchant_id": "x" * 257}, {"device_type": "fridge"}, {"entity_id": ""},
    ]  # fmt: skip
    for change in bad:
        for checked in (model, Event):
            with pytest.raises(ValidationError):
                checked(**{**good, **change})


@pytest.mark.parametrize("name", ALL)
def test_every_shipped_use_case_can_be_used(name: str, tmp_path: Path) -> None:
    with TestClient(create_app(_config(tmp_path, use_case=name))) as client:
        described = client.get("/use_case").json()
        assert described["name"] == name and described["words"]["events"]
        assert "example" not in json.dumps(described)
        # All that can be computed, or those that the use case picks.
        path = name if name.endswith(".yaml") else f"configs/use_cases/{name}.yaml"
        picked = load_yaml(path).get("feature_engineering", {}).get("features")
        assert picked is None or set(picked) < set(_case(name).features)
        assert client.get("/state").json()["features"] == len(picked or _case(name).features)


@pytest.mark.parametrize("name", [LOGINS, MACHINES])
def test_the_whole_way_from_event_to_learned_model(name: str, tmp_path: Path) -> None:
    config = _config(tmp_path, use_case=name)
    app = create_app(config)
    state: ServiceState = app.state.service  # type: ignore[attr-defined]
    source, _ = _build_source({**state.config, "streaming": {**state.config["streaming"], "entity_cardinality": 20}})
    source.drift.drift_start_event = 5500

    first = next(iter(state.use_case.categories))

    def wrong(e: Any) -> bool:  # Something ordinary, that only someone who knows can recognise.
        number = next(iter(state.use_case.numbers))
        typical = state.use_case.numbers[number].example.typical
        return getattr(e, first) in ("DE", "idle") and getattr(e, number) >= typical

    events = [source.event(i, 1000.0 + i / 5) for i in range(1, 7001)]
    normal, changed = events[:5400], events[5400:]
    with TestClient(app) as client:
        out = _run(state, normal[:4000])
        labels = [
            {"event_id": e.event_id, "is_problem": True}
            for e, o in zip(normal, out, strict=False)
            if wrong(e) and o["status"] == "scored"
        ]
        assert client.post("/feedback", json={"labels": labels}, headers=ADMIN).json()["saved"] == len(labels)
        assert client.post("/admin/model/train?kind=fraud", headers=ADMIN).status_code == 200
        _run(state, normal[4000:4500])
        assert client.post("/admin/model/promote", headers=ADMIN).status_code == 200
        out = _run(state, normal[4500:])
        assert not any(o["drift_active"] for o in out)
        flagged = [wrong(e) for e, o in zip(normal[4500:], out, strict=True) if o["is_anomaly"]]
        assert flagged and all(flagged)

        # Nothing may be lost by a restart in the middle.
        restored = build_state(config, allow_restore=False)
        restore_snapshot_payload(restored, json.loads(json.dumps(build_snapshot_payload(state))))
        after = _run(state, changed)
        for a, b in zip(after, _run(restored, changed), strict=True):
            assert (a["score"], a["reasons"], a["drift_active"]) == (b["score"], b["reasons"], b["drift_active"])
        assert after[-1]["drift_active"]
        number = next(iter(state.use_case.numbers))
        assert any(r.startswith(f"{number}:") for r in after[-1]["drift_reasons"])
        text = json.dumps(client.get("/alerts").json())
        assert "payment" not in text and "merchant" not in text


def test_the_api_accepts_only_events_of_its_use_case(tmp_path: Path) -> None:
    reading = {
        "event_id": "1", "ts": 1.0, "entity_id": "press 7", "temperature": -5.0, "vibration": 1.0,
        "pressure": 8.0, "current": 11.0, "mode": "running",
    }  # fmt: skip
    with TestClient(create_app(_config(tmp_path, use_case=MACHINES))) as client:
        assert client.post("/score", json=reading).json()["status"] == "warming_up"
        refused = client.post("/score", json={**reading, "event_id": "2", "vibration": -1.0})
        assert refused.status_code == 422 and refused.json()["detail"][0]["loc"] == ["body", "vibration"]
        payment = {"event_id": "3", "ts": 1.0, "entity_id": "a", "amount": 1.0}
        assert client.post("/score", json=payment).status_code == 422
        fields = client.get("/openapi.json").json()["components"]["schemas"]["Event"]["properties"]
        assert "temperature" in fields and "amount" not in fields


def test_use_case_is_chosen_by_file_or_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert load_config(None).raw["use_case"] == "payments"
    path = _config(tmp_path, use_case=LOGINS)
    raw = load_config(path).raw
    assert set(raw["events"]["numbers"]) == {"failed_attempts"}  # Nothing left over from payments.
    # The file of the service wins over the use case, which wins over base.yaml.
    assert raw["feature_engineering"]["window_seconds"] == 60
    monkeypatch.setenv("USE_CASE", MACHINES)
    raw = load_config(path).raw
    assert raw["drift"]["raw_inputs"]["numeric_fields"] == list(_case(MACHINES).numbers)

    own = tmp_path / "mine.yaml"
    own.write_text(json.dumps({"events": {**load_yaml(LOGINS)["events"], "ids": {}}}))
    monkeypatch.setenv("USE_CASE", str(own))
    assert load_config(None).raw["events"]["ids"] == {}


def test_mistakes_in_a_use_case_are_explained(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    events = load_yaml(MACHINES)["events"]
    number = {"label": "x", "plural": "x"}
    for change, message in (
        ({"numbers": {"ts": number}}, "fixed meaning: ts"),
        ({"numbers": {"a": number, "a_mean": number}}, "used twice or have a fixed meaning: a_mean"),
        ({"numbers": {}, "categories": {}}, "at least one number, category or id"),
        ({"categories": {"mode": {**number, "values": ["on"], "default": "off"}}}, "default must be one of values"),
        ({"numbers": {"Bad Name": number}}, "events.numbers.Bad Name"),
    ):
        own = tmp_path / "mine.yaml"
        own.write_text(json.dumps({"events": {**events, **change}}))
        monkeypatch.setenv("USE_CASE", str(own))
        with pytest.raises(ConfigError, match=message):
            build_state(None, allow_restore=False)
    # Inventing events needs examples. Receiving them does not.
    own.write_text(json.dumps({"events": {**events, "numbers": {"load": number}}}))
    build_state(_config(tmp_path), allow_restore=False)
    monkeypatch.setenv("START_BACKGROUND_STREAM", "true")
    with pytest.raises(ConfigError, match="needs an example"):
        build_state(_config(tmp_path, api={}), allow_restore=False)


def test_the_example_in_the_documentation_works(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    text = Path("docs/use_cases.md").read_text(encoding="utf-8")
    described = re.search(r"```yaml\n(.*?)```", text, re.DOTALL)
    event = re.search(r"-d '(\{.*?\})'", text, re.DOTALL)
    assert described and event
    own = tmp_path / "orders.yaml"
    own.write_text(textwrap.dedent(described[1]), encoding="utf-8")
    monkeypatch.setenv("USE_CASE", str(own))
    with TestClient(create_app(_config(tmp_path))) as client:
        assert client.post("/score", json=json.loads(event[1])).json()["status"] == "warming_up"


def test_a_highlight_needs_a_value_for_nothing() -> None:
    field = {"label": "warning sign", "plural": "warning signs", "highlight": True}
    with pytest.raises(ValueError, match="highlight needs values"):
        CategoryField.model_validate(field)
    assert CategoryField.model_validate({**field, "values": ["none", "possible vandalism"]}).highlight
    # The first value is the one that is not shown.
    for name, category, nothing in (("wikipedia", "warning", "none"), ("weather", "weather", "nothing special")):
        shown = _case(name).categories[category]
        assert shown.highlight and shown.values is not None and shown.values[0] == nothing
