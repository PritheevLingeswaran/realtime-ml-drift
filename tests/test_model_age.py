"""The check that decides whether a scheduled run makes a new model for the public website."""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from src.utils.config import load_yaml

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.skipif(sys.platform != "linux", reason="the script runs on GitHub's Linux machines")
@pytest.mark.parametrize(("minutes_ago", "old"), [(49, "false"), (51, "true"), (None, "true")])
def test_a_new_model_is_made_only_if_the_last_one_is_old(tmp_path: Path, minutes_ago: int | None, old: str) -> None:
    gh = tmp_path / "gh"  # Answers in place of GitHub.
    answer = "exit 1" if minutes_ago is None else f"echo {datetime.now(UTC) - timedelta(minutes=minutes_ago):%Y-%m-%dT%H:%M:%SZ}"
    gh.write_text(f"#!/bin/sh\n{answer}\n", encoding="utf-8")
    gh.chmod(0o755)
    output = tmp_path / "output"
    env = {**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}", "GITHUB_OUTPUT": str(output), "GITHUB_REPOSITORY": "a/b"}
    subprocess.run([ROOT / ".github/model_age.sh", "weather", "live-data", "50"], env=env, check=True, capture_output=True)
    assert output.read_text(encoding="utf-8") == f"weather={old}\n"


def test_the_workflow_checks_the_branches_it_publishes() -> None:
    jobs = load_yaml(".github/workflows/live.yml")["jobs"]
    checks = [line.split()[1:] for line in jobs["check"]["steps"][-1]["run"].splitlines()]
    assert [name for name, _, _ in checks] == ["weather", "wikipedia"]
    for name, branch, _ in checks:
        assert jobs[name]["steps"][-1]["run"].split()[-1] == branch
        assert jobs[name]["needs"] == "check" and jobs[name]["if"] == f"needs.check.outputs.{name} == 'true'"
        assert name in jobs["check"]["outputs"]
