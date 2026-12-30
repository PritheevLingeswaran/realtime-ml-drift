from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from src.api.app import create_app
from src.monitoring.history import MAX_SAMPLES, History
from src.streaming.runner import ServiceState
from tests.test_shadow_model import CONFIG, _events, _run

FRONTEND = Path(__file__).resolve().parents[1] / "frontend"


def test_history_keeps_half_an_hour_of_samples() -> None:
    history = History()
    now = 1000.0
    for _ in range(MAX_SAMPLES + 10):
        assert history.is_due(now)
        history.add(now, anomaly_rate=0.01)
        assert not history.is_due(now + 1.9)
        now += 2.0
    assert len(history.samples()) == MAX_SAMPLES
    # After the clock was set back, sampling must not stop until it has caught up.
    assert history.is_due(now - 500.0)


def test_dashboard_gets_every_figure_it_shows(tmp_path: Path) -> None:
    config = tmp_path / "config.yaml"
    config.write_text(CONFIG, encoding="utf-8")
    app = create_app(str(config))
    with TestClient(app) as client:
        assert client.get("/history").json() == []
        service: ServiceState = app.state.service  # type: ignore[attr-defined]
        _run(service, _events(0, 1000))
        state, history = client.get("/state").json(), client.get("/history").json()
        assert len(history) == 1
        # The page continues the history with answers of /state, so both need the same names.
        assert set(history[0]) - {"t"} <= set(state)
        assert state["processed_events_total"] == 1000
        assert state["target_anomaly_rate"] == 0.01 and state["frauds_needed_to_train"] == 50

        page = client.get("/")
        assert "default-src 'self'" in page.headers["content-security-policy"]
        # With that rule, anything from another website or inline would silently not work.
        files = re.findall(r'(?:src|href)="((?!#|https://github)[^"]+)"', page.text)
        assert len(files) >= 4
        for file in files:
            assert client.get(f"/{file}").status_code == 200, file
        assert client.get("/js/app.js").headers["content-type"].startswith("text/javascript")
        assert not re.search(r"<style|\sstyle=|\son\w+=|<script(?![^>]*\ssrc=)", page.text)


RECORDINGS = sorted((FRONTEND / "demo").glob("*.json"))


@pytest.mark.parametrize("path", RECORDINGS, ids=lambda p: p.stem)
def test_recording_has_the_figures_of_the_current_service(path: Path, tmp_path: Path) -> None:
    recording = json.loads(path.read_text(encoding="utf-8"))
    config = tmp_path / "config.yaml"
    config.write_text(CONFIG, encoding="utf-8")
    with TestClient(create_app(str(config))) as client:
        expected = set(client.get("/state").json())
        described = client.get("/use_case").json()
    for frame in recording["frames"]:
        assert set(frame["state"]) == expected
        for alert in frame["new_alerts"]:
            assert all({"value_text", "typical_text"} <= set(r) for r in alert["reasons"])
    assert set(recording["use_case"]) == set(described)
    assert recording["use_case"]["name"] == path.stem
    kinds = [f["state"]["model_kind"] for f in recording["frames"]]
    assert (kinds[0], kinds[-1]) == ("anomaly", "fraud")
    # Nothing was arranged to change in the real edits.
    if path.stem != "wikipedia":
        assert any(f["state"]["drift_active"] for f in recording["frames"])
    assert "recording" in recording["about"]


def test_every_recording_is_offered() -> None:
    source = (FRONTEND / "js" / "source.js").read_text(encoding="utf-8")
    offered = re.search(r"RECORDINGS = \[(.*?)\]", source)
    assert offered and sorted(re.findall(r"\w+", offered[1])) == [p.stem for p in RECORDINGS]
