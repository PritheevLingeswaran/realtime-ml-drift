from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

import yaml
from pydantic import ValidationError

from src.schemas.use_case import UseCase


def deep_merge(a: dict[str, Any], b: dict[str, Any]) -> dict[str, Any]:
    """Merge b into a recursively (b wins)."""
    out = dict(a)
    for k, v in b.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = deep_merge(out[k], v)
        else:
            out[k] = v
    return out


def load_yaml(path: str) -> dict[str, Any]:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def _use_case_path(name: str) -> str:
    return name if name.endswith((".yaml", ".yml")) else f"configs/use_cases/{name}.yaml"


def _fill_in_fields(cfg: dict[str, Any]) -> None:
    """Settings that list fields use all fields of the use case when they are null."""
    try:
        case = UseCase.model_validate(cfg.get("events"))
    except ValidationError:
        return  # validate_config reports this together with all other problems.
    for section, key, everything in (
        (cfg.get("feature_engineering"), "features", case.features),
        (cfg.get("drift", {}).get("raw_inputs"), "numeric_fields", list(case.numbers)),
        (cfg.get("drift", {}).get("raw_inputs"), "categorical_fields", list(case.categories)),
    ):
        if section is not None and section.get(key) is None:
            section[key] = everything


@dataclass(frozen=True)
class AppConfig:
    raw: dict[str, Any]

    @property
    def env(self) -> str:
        return str(self.raw.get("app", {}).get("env", "dev"))


def load_config(config_path: str | None) -> AppConfig:
    """
    Load config using a production pattern:
    - Always load configs/base.yaml first
    - Then the use case: what an event is (USE_CASE, or use_case in any of the files)
    - Then merge an optional env override file (dev/prod) on top
    - Then merge optional overlays from CONFIG_OVERLAYS env var
    - Then apply small env var overrides (see .env.example)
    """
    default_base = os.environ.get("CONFIG_BASE", "configs/base.yaml")
    cfg = load_yaml(default_base)

    # --config, or else CONFIG_PATH, is an overlay on the base and not a replacement.
    # More overlays can follow, separated by commas.
    override_path = config_path or os.environ.get("CONFIG_PATH")
    paths = [override_path] if override_path and (config_path or override_path != default_base) else []
    paths += [x.strip() for x in os.environ.get("CONFIG_OVERLAYS", "").split(",") if x.strip()]
    overlays = [load_yaml(p) for p in paths]

    names = [os.environ.get("USE_CASE"), *(o.get("use_case") for o in reversed(overlays)), cfg.get("use_case")]
    use_case = str(next((n for n in names if n), "payments"))
    for overlay in (load_yaml(_use_case_path(use_case)), *overlays, {"use_case": use_case}):
        cfg = deep_merge(cfg, overlay)

    # Minimal env overrides
    cfg.setdefault("app", {})
    cfg["app"]["env"] = os.environ.get("APP_ENV", cfg["app"].get("env", "dev"))
    seed = os.environ.get("SEED")
    if seed is not None:
        cfg["app"]["seed"] = int(seed)

    cfg.setdefault("monitoring", {})
    cfg["monitoring"]["log_level"] = os.environ.get(
        "LOG_LEVEL", cfg["monitoring"].get("log_level", "INFO")
    )

    cfg.setdefault("api", {})
    cfg["api"]["host"] = os.environ.get("API_HOST", cfg["api"].get("host", "0.0.0.0"))
    if "START_BACKGROUND_STREAM" in os.environ:
        value = os.environ["START_BACKGROUND_STREAM"].strip().lower()
        if value not in ("true", "false"):
            raise ValueError("START_BACKGROUND_STREAM must be true or false")
        cfg["api"]["start_background_stream"] = value == "true"
    for key in ("bootstrap_servers", "security_protocol", "sasl_mechanism"):
        value = os.environ.get(f"KAFKA_{key.upper()}")
        if value:
            cfg.setdefault("streaming", {}).setdefault("kafka", {})[key] = value
    port = os.environ.get("API_PORT")
    cfg["api"]["port"] = int(port) if port else int(cfg["api"].get("port", 8000))

    _fill_in_fields(cfg)
    return AppConfig(raw=cfg)
