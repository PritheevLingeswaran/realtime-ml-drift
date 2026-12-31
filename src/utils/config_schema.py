"""Checks configuration at startup, so mistakes fail loudly instead of being ignored."""

from __future__ import annotations

import os
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from src.schemas.use_case import UseCase
from src.streaming import weather_source, wikipedia_source
from src.streaming.weather_source import WeatherConfig
from src.streaming.wikipedia_source import WikipediaConfig

Fraction = Annotated[float, Field(ge=0, le=1)]
PositiveInt = Annotated[int, Field(gt=0)]
NonNegative = Annotated[float, Field(ge=0)]
NO_EXAMPLES = (
    "streaming.source synthetic invents events, and for that every field in events needs an example. "
    "Add them, or set api.start_background_stream to false and send events to POST /score"
)
MIN_KEY_LENGTH = 16
DEFAULT_ADMIN_KEY = "change-me"


class ConfigError(ValueError):
    pass


class _Section(BaseModel):
    # Unknown keys are errors, because a misspelt setting would otherwise do nothing.
    model_config = ConfigDict(extra="forbid")


class _App(_Section):
    name: str
    env: str
    seed: int


class _Idempotency(_Section):
    dedupe_cache_size: PositiveInt = 200_000


class _Ingestion(_Section):
    queue_max_size: PositiveInt = 5000
    overload_policy: Literal["backpressure", "drop"] = "backpressure"
    drop_on_overflow: bool = False
    lag_circuit_breaker_seconds: NonNegative = 5.0
    max_future_skew_seconds: NonNegative = 300.0


class _MicroBatch(_Section):
    enabled: bool = False
    batch_size: PositiveInt = 128
    flush_ms: NonNegative = 50


class _Kafka(_Section):
    bootstrap_servers: str
    topic: str
    group_id: str
    dlq_topic: str | None = None
    poll_timeout_ms: PositiveInt = 500
    commit_interval_ms: NonNegative = 1000
    security_protocol: Literal["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"] = "PLAINTEXT"
    sasl_mechanism: Literal["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] | None = None


class _SyntheticDrift(_Section):
    enabled: bool = True
    drift_start_event: Annotated[int, Field(ge=0)] = 0
    drift_type: Literal["mean_shift_amount", "new_category", "bursty_entities"] = (
        "mean_shift_amount"
    )


class _Wikipedia(_Section):
    history_hours: Annotated[float, Field(ge=0, le=72)] = 6.0
    user_agent: Annotated[str, Field(min_length=1, max_length=300)] = WikipediaConfig.user_agent


class _Weather(_Section):
    history_hours: Annotated[float, Field(ge=0, le=24)] = 24.0
    poll_seconds: Annotated[float, Field(ge=30)] = 60.0
    user_agent: Annotated[str, Field(min_length=1, max_length=300)] = WeatherConfig.user_agent


class _Streaming(_Section):
    source: Literal["synthetic", "replay", "kafka", "wikipedia", "weather"]
    replay_path: str
    event_rate_per_sec: Annotated[float, Field(gt=0)]
    max_events: Annotated[int, Field(ge=0)]
    entity_cardinality: PositiveInt
    idempotency: _Idempotency = _Idempotency()
    ingestion: _Ingestion = _Ingestion()
    micro_batch: _MicroBatch = _MicroBatch()
    kafka: _Kafka
    wikipedia: _Wikipedia = _Wikipedia()
    weather: _Weather = _Weather()
    drift: _SyntheticDrift = _SyntheticDrift()


class _Features(_Section):
    window_seconds: PositiveInt
    burn_in_seconds: NonNegative | None = None
    max_gap_seconds: Annotated[float, Field(gt=0)] | None = None
    max_events_per_entity: Annotated[int, Field(ge=2)]
    max_entities: PositiveInt = 200_000
    # null in a file means all features of the use case.
    features: Annotated[list[str], Field(min_length=1)]


class _IsolationForest(_Section):
    n_estimators: PositiveInt
    contamination: Annotated[float, Field(gt=0, le=0.5)]
    random_state: int


class _ShadowModel(_Section):
    train_events: Annotated[int, Field(ge=100)] = 5000
    min_shadow_events: Annotated[int, Field(ge=100)] = 2000
    comparison_events: PositiveInt = 5000

    @model_validator(mode="after")
    def _promotion_is_possible(self) -> _ShadowModel:
        if self.min_shadow_events > self.comparison_events:
            raise ValueError("min_shadow_events must not be larger than comparison_events")
        return self


class _Model(_Section):
    type: Literal["isolation_forest", "zscore"]
    warmup_events: PositiveInt
    isolation_forest: _IsolationForest


class _FeatureChecks(_Section):
    ks_pvalue_threshold: Fraction
    psi_threshold: NonNegative


class _Adwin(_Section):
    enabled: bool
    delta: Annotated[float, Field(gt=0, lt=1)]


class _PredictionChecks(_FeatureChecks):
    adwin: _Adwin


class _ScoreWeights(_Section):
    psi: NonNegative
    ks: NonNegative
    prediction: NonNegative


class _RawInputs(_Section):
    enabled: bool = False
    cycle: Literal["none", "day", "week"] = "none"
    reference_events: PositiveInt = 2000
    reference_cycles: PositiveInt = 1
    reference_events_per_hour: PositiveInt = 1000
    window_events: PositiveInt = 1000
    min_samples: PositiveInt = 200
    numeric_fields: list[str] = []
    categorical_fields: list[str] = []
    alpha: Annotated[float, Field(gt=0, lt=1)] = 1e-4
    min_ks: Fraction = 0.10
    min_psi: NonNegative = 0.10
    tail_fraction: Annotated[float, Field(gt=0, lt=1)] = 0.005
    min_tail_ratio: Annotated[float, Field(ge=1)] = 3.0
    enter_consecutive: PositiveInt = 2
    exit_consecutive: PositiveInt = 2

    @model_validator(mode="after")
    def _window_can_be_judged(self) -> _RawInputs:
        if self.min_samples > self.window_events:
            raise ValueError("min_samples must not be larger than window_events")
        return self


class _SmallDrift(_Section):
    enabled: bool = False
    reference_events: PositiveInt = 5000
    window_events: PositiveInt = 5000
    min_samples: PositiveInt = 2500
    min_ks: Fraction = 0.05
    min_psi: NonNegative = 0.02
    min_tail_ratio: Annotated[float, Field(ge=1)] = 2.0

    @model_validator(mode="after")
    def _window_can_be_judged(self) -> _SmallDrift:
        if self.min_samples > self.window_events:
            raise ValueError("min_samples must not be larger than window_events")
        return self


class _Drift(_Section):
    reference_window_events: PositiveInt
    current_window_events: PositiveInt
    window_size: PositiveInt
    evaluation_interval: PositiveInt
    periodic_expensive_checks_enabled: bool
    check_interval_events: PositiveInt
    min_samples: PositiveInt
    threshold_method: Literal["adaptive", "fixed"]
    threshold_k: float
    fixed_score_threshold: NonNegative
    feature_vote_fraction: Fraction
    smoothing_consecutive: PositiveInt
    alert_cooldown_events: Annotated[int, Field(ge=0)]
    baseline_min_evals: PositiveInt
    mean_shift_z_threshold: NonNegative
    feature_threshold_k: float
    adaptive_score_quantile: Fraction
    feature_alert_score_threshold: NonNegative
    norm_cap: NonNegative
    warning_enter_mult: NonNegative
    warning_exit_mult: NonNegative
    critical_enter_mult: NonNegative
    critical_exit_mult: NonNegative
    warning_vote_fraction: Fraction
    critical_vote_fraction: Fraction
    warning_consecutive: PositiveInt
    critical_consecutive: PositiveInt
    score_weights: _ScoreWeights
    feature_checks: _FeatureChecks
    prediction_checks: _PredictionChecks
    raw_inputs: _RawInputs = _RawInputs()
    small_drift: _SmallDrift = _SmallDrift()

    @model_validator(mode="after")
    def _window_can_be_judged(self) -> _Drift:
        if self.min_samples > self.window_size:
            raise ValueError("min_samples must not be larger than window_size")
        return self


class _Adaptation(_Section):
    enabled: bool
    target_anomaly_rate: Fraction
    min_history: PositiveInt = 200
    history_window_size: PositiveInt = 2000
    recompute_interval_events: PositiveInt = 1
    update_interval_events: PositiveInt = 1
    initial_threshold: Fraction
    min_threshold: Fraction
    max_threshold: Fraction
    max_step: NonNegative
    cooldown_seconds: NonNegative
    audit_log_min_delta: NonNegative = 0.0
    audit_log_cooldown_seconds: NonNegative = 0.0
    adapt_during_drift: bool = False
    rate_feedback_enabled: bool = False
    target_tolerance_abs: NonNegative = 0.0

    @model_validator(mode="after")
    def _limits_are_ordered(self) -> _Adaptation:
        if not self.min_threshold <= self.initial_threshold <= self.max_threshold:
            raise ValueError("need min_threshold <= initial_threshold <= max_threshold")
        if self.min_history > self.history_window_size:
            raise ValueError("min_history must not be larger than history_window_size")
        return self


class _Logging(_Section):
    sample_rate: Fraction = 0.01


class _Prometheus(_Section):
    enabled: bool = True


class _Monitoring(_Section):
    structured_logs: bool = True
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
    snapshot_interval_seconds: NonNegative = 120
    alert_buffer_size: PositiveInt
    alert_sink_max_bytes: PositiveInt = 50_000_000
    logging: _Logging = _Logging()
    prometheus: _Prometheus = _Prometheus()


class _Api(_Section):
    host: str
    port: Annotated[int, Field(ge=1, le=65535)]
    start_background_stream: bool
    max_alerts_returned: PositiveInt
    max_request_bytes: PositiveInt
    max_requests_per_minute_per_ip: PositiveInt
    cors_allowed_origins: list[str] = []


class _Snapshot(_Section):
    enabled: bool = True
    path: Annotated[str, Field(min_length=1)]
    interval_seconds: NonNegative = 60
    check_interval_events: PositiveInt = 100


class _State(_Section):
    restore_on_startup: bool = True
    snapshot: _Snapshot


class _Feedback(_Section):
    max_events: Annotated[int, Field(ge=1000)] = 2_000_000
    label_delay_seconds: NonNegative = 604_800
    min_frauds: Annotated[int, Field(ge=20)] = 50
    problems_report_themselves: bool = False


class _Security(_Section):
    admin_api_key: str = ""
    require_api_key: bool = False


class _Config(_Section):
    app: _App
    use_case: str
    events: UseCase
    streaming: _Streaming
    feature_engineering: _Features
    model: _Model
    shadow_model: _ShadowModel = _ShadowModel()
    drift: _Drift
    adaptation: _Adaptation
    monitoring: _Monitoring
    api: _Api
    state: _State
    feedback: _Feedback = _Feedback()
    security: _Security
    # Used by benchmark scripts only.
    benchmarking: dict[str, Any] = {}
    benchmark_profile: dict[str, Any] = {}
    benchmark: dict[str, Any] = {}
    workload: dict[str, Any] = {}


def _field_problems(cfg: dict[str, Any]) -> list[str]:
    """Fields that the use case does not have. Checked apart, so that all problems show at once."""
    try:
        case = UseCase.model_validate(cfg.get("events"))
    except ValidationError:
        return []  # Already reported.
    def section(parent: dict[str, Any], key: str) -> dict[str, Any]:
        found = parent.get(key)
        return found if isinstance(found, dict) else {}  # A wrong type is already reported.

    name = cfg.get("use_case")
    raw = section(section(cfg, "drift"), "raw_inputs")
    problems = []
    for setting, used, known in (
        ("feature_engineering.features", section(cfg, "feature_engineering").get("features"), case.features),
        ("drift.raw_inputs.numeric_fields", raw.get("numeric_fields"), case.numbers),
        ("drift.raw_inputs.categorical_fields", raw.get("categorical_fields"), case.categories),
    ):
        unknown = [str(f) for f in used if f not in known] if isinstance(used, list) else []
        if unknown:
            problems.append(
                f"  {setting}: {', '.join(unknown)} not in use case {name}, which has {', '.join(known)}"
            )
    fields = (set(case.numbers), set(case.categories), set(case.ids))
    for source, filled in (("wikipedia", wikipedia_source), ("weather", weather_source)):
        chosen = section(cfg, "streaming").get("source") == source
        if chosen and fields != (filled.NUMBERS, filled.CATEGORIES, filled.IDS):
            problems.append(f"  streaming.source: {source} needs use_case {source}, or one with the same fields")
    # Payments have a generator of their own.
    synthetic = section(cfg, "streaming").get("source") == "synthetic"
    invents_events = synthetic and section(cfg, "api").get("start_background_stream")
    if invents_events and name != "payments" and not case.has_examples:
        problems.append(f"  streaming.source: {NO_EXAMPLES}")
    return problems


def validate_config(cfg: dict[str, Any]) -> None:
    """Raise ConfigError with a readable list of problems."""
    problems = []
    try:
        _Config.model_validate(cfg)
    except ValidationError as ex:
        # Input values are left out, because they could contain secrets.
        problems = [
            f"  {'.'.join(str(x) for x in err['loc']) or 'config'}: {err['msg']}"
            for err in ex.errors(include_input=False, include_url=False)
        ]
    problems += _field_problems(cfg)
    if problems:
        raise ConfigError("Invalid configuration:\n" + "\n".join(problems))


def admin_api_key(cfg: dict[str, Any]) -> str:
    return os.environ.get("RTML_ADMIN_API_KEY") or str(cfg["security"].get("admin_api_key") or "")


def client_api_key() -> str:
    return os.environ.get("RTML_API_KEY", "")


def is_production(cfg: dict[str, Any]) -> bool:
    return str(cfg["app"]["env"]).lower() in ("prod", "production")


def check_production_safety(cfg: dict[str, Any], *, serves_api: bool = True) -> None:
    """Refuse to start in production with settings that are only fine on a laptop."""
    problems = []
    starts_stream = bool(cfg["api"]["start_background_stream"]) or not serves_api
    if is_production(cfg) and starts_stream and cfg["streaming"]["source"] != "kafka":
        problems.append(
            f"streaming.source is {cfg['streaming']['source']!r}, which would mix test data "
            "into real traffic. Use kafka, or set api.start_background_stream to false."
        )
    kafka = cfg["streaming"]["kafka"]
    if starts_stream and cfg["streaming"]["source"] == "kafka":
        uses_sasl = str(kafka.get("security_protocol", "")).startswith("SASL")
        if uses_sasl and not (os.environ.get("KAFKA_USERNAME") and os.environ.get("KAFKA_PASSWORD")):
            problems.append("Set KAFKA_USERNAME and KAFKA_PASSWORD, or use a protocol without SASL.")
    if serves_api and is_production(cfg):
        key = admin_api_key(cfg)
        if key == DEFAULT_ADMIN_KEY or len(key) < MIN_KEY_LENGTH:
            problems.append(f"Set RTML_ADMIN_API_KEY to at least {MIN_KEY_LENGTH} characters.")
        if "*" in cfg["api"].get("cors_allowed_origins", []):
            problems.append("api.cors_allowed_origins must list exact origins, not '*'.")
        if not cfg["security"].get("require_api_key", False):
            problems.append("security.require_api_key must be true.")
    if serves_api and cfg["security"].get("require_api_key", False):
        if len(client_api_key()) < MIN_KEY_LENGTH:
            problems.append(f"Set RTML_API_KEY to at least {MIN_KEY_LENGTH} characters.")
        elif client_api_key() == admin_api_key(cfg):
            problems.append("RTML_API_KEY and RTML_ADMIN_API_KEY must be different.")
    if problems:
        raise ConfigError("Refusing to start:\n" + "\n".join(f"  {p}" for p in problems))
