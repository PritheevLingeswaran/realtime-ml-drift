from __future__ import annotations

import asyncio
import contextlib
import functools
import os
import signal
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Literal

import numpy as np
import structlog

from src.drift.adaptation import AdaptationConfig, ThresholdController
from src.drift.monitor import DriftConfig, DriftMonitor
from src.drift.raw_inputs import RawInputConfig
from src.feature_engineering.featurizer import Featurizer, Row
from src.feature_engineering.window_store import EntityWindowStore, WindowConfig
from src.feedback.store import FeedbackConfig, FeedbackStore, FeedbackStoreError
from src.models.errors import ModelActionError
from src.models.explain import explain, summary
from src.models.fraud_model import train_and_test
from src.models.scorer import ModelScorer
from src.models.shadow import Scorer, ShadowConfig, ShadowModel
from src.monitoring import metrics as m
from src.monitoring.alerts import AlertStore
from src.monitoring.history import History
from src.monitoring.logger import configure_logging
from src.schemas.alert_schema import Alert
from src.schemas.event_schema import BaseEvent
from src.schemas.use_case import UseCase
from src.streaming.state_store import (
    SnapshotStore,
    build_snapshot_payload,
    restore_snapshot_payload,
)
from src.streaming.weather_source import WeatherConfig, WeatherSource
from src.streaming.wikipedia_source import Report, WikipediaConfig, WikipediaSource
from src.utils.config import load_config
from src.utils.config_schema import (
    NO_EXAMPLES,
    ConfigError,
    check_production_safety,
    is_production,
    validate_config,
)
from src.utils.ids import stable_id

STOP_TIMEOUT_S = 5.0
RECENT_LAG_S = 120.0


@dataclass
class RuntimeState:
    # Why: idempotency is mandatory for at-least-once ingestion and replay safety.
    seen_event_ids: deque[str]
    seen_event_set: set[str]
    restored: bool = False
    restored_at_unix: float | None = None
    last_snapshot_unix: float | None = None
    last_snapshot_attempt_unix: float | None = None
    lag_circuit_open: bool = False
    lag_samples: deque[tuple[float, float]] = field(default_factory=lambda: deque(maxlen=5000))  # (time, lag)
    queue_depth_samples: deque[float] = field(default_factory=lambda: deque(maxlen=5000))
    max_processing_lag_seconds: float = 0.0
    dropped_events_total: int = 0
    offered_events_total: int = 0
    overload_alert_emitted: bool = False
    duplicate_events_total: int = 0
    processed_events_total: int = 0
    # Burn-in tracking, see _in_burn_in.
    last_event_ts: float | None = None
    burn_in_start_ts: float | None = None
    burn_in_done: bool = False
    stream_status: str = "stopped"


@dataclass
class ServiceState:
    """Holds mutable runtime state for API and stream processor."""

    config: dict[str, Any]
    use_case: UseCase
    featurizer: Featurizer
    models: ShadowModel
    feedback: FeedbackStore
    drift: DriftMonitor
    threshold: ThresholdController
    alerts: AlertStore
    logger: structlog.BoundLogger
    runtime: RuntimeState
    snapshot_store: SnapshotStore | None = None
    history: History = field(default_factory=History)

    @property
    def scorer(self) -> Scorer:
        """The model whose scores are used."""
        return self.models.live


@dataclass
class MicroBatchConfig:
    enabled: bool
    batch_size: int
    flush_ms: int


@dataclass
class QueueItem:
    event: BaseEvent | None  # None: nothing to process, only acknowledge.
    ingest_wall_ts: float
    on_success: Callable[[], Awaitable[None]] | None = None
    on_failure: Callable[[str], Awaitable[None]] | None = None


def _build_source(
    config: dict[str, Any], report: Report | None = None, last_scored: float | None = None
) -> tuple[Any, bool]:
    from src.streaming.sources import (
        DriftScenario,
        JSONLReplaySource,
        SyntheticEventSource,
        SyntheticTransactionSource,
    )

    scfg = config["streaming"]
    drift_cfg = scfg.get("drift", {})
    drift = DriftScenario(
        enabled=bool(drift_cfg.get("enabled", True)),
        drift_start_event=int(drift_cfg.get("drift_start_event", 0)),
        drift_type=str(drift_cfg.get("drift_type", "mean_shift_amount")),
    )

    if scfg["source"] == "synthetic":
        use_case = UseCase.model_validate(config["events"])
        # Payments have their own generator, because published results depend on its exact stream.
        kind = SyntheticTransactionSource
        if config["use_case"] != "payments":
            if not use_case.has_examples:
                raise ConfigError(NO_EXAMPLES)
            kind = functools.partial(SyntheticEventSource, use_case=use_case)
        src = kind(
            seed=int(config["app"]["seed"]),
            event_rate_per_sec=float(scfg["event_rate_per_sec"]),
            entity_cardinality=int(scfg["entity_cardinality"]),
            max_events=int(scfg["max_events"]),
            drift=drift,
        )
        return src, False

    if scfg["source"] == "replay":
        src = JSONLReplaySource(
            path=str(scfg["replay_path"]),
            speedup=20.0 if config["app"]["env"] == "dev" else 1.0,
            event_model=UseCase.model_validate(config["events"]).event_model(),
        )
        return src, False

    if scfg["source"] in ("wikipedia", "weather"):

        async def nobody(labels: dict[str, bool]) -> list[str]:
            return []

        event_model = UseCase.model_validate(config["events"]).event_model()
        if scfg["source"] == "weather":
            weather = WeatherConfig(**scfg.get("weather", {}))
            return WeatherSource(weather, event_model, report or nobody), False
        wikipedia = WikipediaConfig(**scfg.get("wikipedia", {}))
        return WikipediaSource(wikipedia, event_model, report or nobody, last_scored=last_scored), False

    if scfg["source"] == "kafka":
        from src.streaming.kafka_source import KafkaConfig, KafkaEventSource

        kcfg = scfg.get("kafka", {})
        src = KafkaEventSource(
            KafkaConfig(
                enabled=True,
                bootstrap_servers=str(kcfg["bootstrap_servers"]),
                topic=str(kcfg["topic"]),
                group_id=str(kcfg["group_id"]),
                dlq_topic=str(kcfg.get("dlq_topic")) if kcfg.get("dlq_topic") else None,
                poll_timeout_ms=int(kcfg.get("poll_timeout_ms", 500)),
                commit_interval_ms=int(kcfg.get("commit_interval_ms", 1000)),
                security_protocol=str(kcfg.get("security_protocol", "PLAINTEXT")),
                sasl_mechanism=kcfg.get("sasl_mechanism"),
                # Secrets come from the environment only, never from config files.
                username=os.environ.get("KAFKA_USERNAME"),
                password=os.environ.get("KAFKA_PASSWORD"),
            ),
            event_model=UseCase.model_validate(config["events"]).event_model(),
        )
        return src, True

    raise ValueError(f"Unknown streaming source: {scfg['source']}")


def _build_runtime(cfg: dict[str, Any]) -> RuntimeState:
    dedupe_size = int(cfg.get("streaming", {}).get("idempotency", {}).get("dedupe_cache_size", 200000))
    return RuntimeState(seen_event_ids=deque(maxlen=max(1, dedupe_size)), seen_event_set=set())


def _mark_seen(state: ServiceState, event_id: str) -> None:
    if len(state.runtime.seen_event_ids) == state.runtime.seen_event_ids.maxlen and state.runtime.seen_event_ids:
        old = state.runtime.seen_event_ids.popleft()
        state.runtime.seen_event_set.discard(old)
    state.runtime.seen_event_ids.append(event_id)
    state.runtime.seen_event_set.add(event_id)


def _is_duplicate(state: ServiceState, event_id: str, source: str) -> bool:
    if event_id in state.runtime.seen_event_set:
        state.runtime.duplicate_events_total += 1
        m.DUPLICATE_EVENTS_TOTAL.labels(source=source).inc()
        if state.runtime.duplicate_events_total == 1 or (state.runtime.duplicate_events_total % 1000) == 0:
            state.logger.info(
                "duplicate_event_skipped",
                audit_type="idempotency",
                event_id=event_id,
                source=source,
                duplicate_events_total=int(state.runtime.duplicate_events_total),
            )
        return True
    return False


def _emit_lag_circuit_alert(state: ServiceState, lag_s: float) -> None:
    alert = Alert(
        alert_id=stable_id("lag_circuit", int(time.time())),
        ts=float(time.time()),
        entity_id="system",
        event_id="lag-circuit-breaker",
        score=1.0,
        threshold=1.0,
        severity="critical",
        reason="processing_lag_threshold_exceeded",
        learn=False,
        drift_state={"processing_lag_seconds": float(lag_s)},
        metadata={"component": "stream_processor"},
    )
    state.alerts.add(alert)
    m.ALERTS_EMITTED.labels(severity="critical").inc()


def _emit_drop_alert(state: ServiceState, queue_depth: int) -> None:
    if state.runtime.overload_alert_emitted:
        return
    state.runtime.overload_alert_emitted = True
    drop_rate = state.runtime.dropped_events_total / max(1, state.runtime.offered_events_total)
    alert = Alert(
        alert_id=stable_id("overload_drop", int(time.time())),
        ts=float(time.time()),
        entity_id="system",
        event_id="queue-overload-drop",
        score=1.0,
        threshold=1.0,
        severity="critical",
        reason="queue_overload_drop_policy_triggered",
        learn=False,
        drift_state={},
        metadata={
            "component": "stream_processor",
            "queue_depth": int(queue_depth),
            "dropped_events_total": int(state.runtime.dropped_events_total),
            "offered_events_total": int(state.runtime.offered_events_total),
            "drop_rate": float(drop_rate),
            "overload_policy": "drop",
        },
    )
    state.alerts.add(alert)
    m.ALERTS_EMITTED.labels(severity="critical").inc()


def _record_queue_depth(state: ServiceState, depth: int) -> None:
    depth_f = float(max(0, depth))
    state.runtime.queue_depth_samples.append(depth_f)
    m.QUEUE_DEPTH.set(depth_f)


def _record_drop(state: ServiceState, queue_depth: int) -> None:
    state.runtime.dropped_events_total += 1
    m.DROPPED_EVENTS_TOTAL.inc()
    m.QUEUE_OVERFLOW_TOTAL.labels(policy="drop").inc()
    drop_rate = state.runtime.dropped_events_total / max(1, state.runtime.offered_events_total)
    m.DROP_RATE.set(float(drop_rate))
    _emit_drop_alert(state, queue_depth)
    if state.runtime.dropped_events_total == 1 or (state.runtime.dropped_events_total % 100) == 0:
        # Why: explicit overload drops are operationally significant and must leave an audit trail.
        state.logger.error(
            "overload_drop",
            audit_type="overload",
            reason="queue_full",
            overload_policy="drop",
            queue_depth=int(queue_depth),
            dropped_events_total=int(state.runtime.dropped_events_total),
            offered_events_total=int(state.runtime.offered_events_total),
            drop_rate=float(drop_rate),
        )


def _apply_processing_lag(state: ServiceState, event_ts: float | None, ingest_wall_ts: float | None) -> None:
    now = time.time()
    queue_lag_s = max(0.0, now - float(ingest_wall_ts)) if ingest_wall_ts is not None else None
    event_age_s = max(0.0, now - float(event_ts)) if event_ts is not None else None
    lag_s = queue_lag_s if queue_lag_s is not None else event_age_s
    if lag_s is None:
        return
    state.runtime.lag_samples.append((now, lag_s))
    state.runtime.max_processing_lag_seconds = max(state.runtime.max_processing_lag_seconds, lag_s)
    m.PROCESSING_LAG_SECONDS.set(lag_s)
    m.PROCESSING_LAG_HISTOGRAM.observe(event_age_s if event_age_s is not None else lag_s)
    m.MAX_PROCESSING_LAG_SECONDS.set(state.runtime.max_processing_lag_seconds)

    lag_limit = float(
        state.config.get("streaming", {}).get("ingestion", {}).get("lag_circuit_breaker_seconds", 5.0)
    )
    if lag_s > lag_limit and not state.runtime.lag_circuit_open:
        # Why: if processor lag explodes, freeze automation first to avoid unsafe autonomous threshold changes.
        state.threshold.freeze("lag_circuit_breaker")
        state.runtime.lag_circuit_open = True
        state.logger.warning("lag_circuit_opened", lag_seconds=lag_s, lag_limit_seconds=lag_limit)
        _emit_lag_circuit_alert(state, lag_s)


def _recent_lags(state: ServiceState) -> np.ndarray:
    """Without the time limit, a slow stream would show the lag of its start for hours."""
    since = time.time() - RECENT_LAG_S
    return np.array([lag for t, lag in state.runtime.lag_samples if t >= since], dtype=float)


def _try_snapshot(state: ServiceState) -> None:
    store = state.snapshot_store
    if store is None:
        return
    snap_cfg = state.config.get("state", {}).get("snapshot", {})
    interval_s = float(snap_cfg.get("interval_seconds", 60))
    check_interval_events = int(snap_cfg.get("check_interval_events", 100))
    now = time.time()
    if (state.runtime.processed_events_total % max(1, check_interval_events)) != 0:
        return
    last_attempt = state.runtime.last_snapshot_attempt_unix
    if last_attempt is not None and (now - last_attempt) < interval_s:
        return
    # Set before saving, so that a failing disk is retried once per interval, not on every event.
    state.runtime.last_snapshot_attempt_unix = now

    def _on_done(error: BaseException | None) -> None:
        _record_snapshot_result(state, error)

    try:
        store.save_in_background(build_snapshot_payload(state), _on_done)
    except Exception as ex:  # noqa: BLE001 - a snapshot problem must never stop scoring.
        _record_snapshot_result(state, ex)


def _record_snapshot_result(state: ServiceState, error: BaseException | None) -> None:
    if error is None:
        state.runtime.last_snapshot_unix = time.time()
        m.LAST_SNAPSHOT_TIMESTAMP.set(time.time())
        return
    m.ERRORS_TOTAL.labels(component="snapshot").inc()
    state.logger.error("snapshot_failed", error=str(error))


def save_final_snapshot(state: ServiceState) -> None:
    """Save state on shutdown, so that a normal restart loses nothing."""
    state.feedback.close()
    store = state.snapshot_store
    if store is None:
        return
    store.close()
    try:
        store.save(build_snapshot_payload(state))
    except Exception as ex:  # noqa: BLE001
        _record_snapshot_result(state, ex)
        return
    _record_snapshot_result(state, None)
    state.logger.info("final_snapshot_saved", path=store.path)


def _should_sample_threshold_log(state: ServiceState, event_id: str) -> bool:
    sample_rate = float(state.config.get("monitoring", {}).get("logging", {}).get("sample_rate", 0.01))
    if sample_rate >= 1.0:
        return True
    if sample_rate <= 0.0:
        return False
    # Why: deterministic hash-based sampling keeps replay behavior stable while avoiding per-event log I/O.
    bucket = stable_id("threshold-log-sample", event_id)
    return (int(bucket[:8], 16) / 0xFFFFFFFF) < sample_rate


def build_state(config_path: str | None, *, allow_restore: bool | None = None) -> ServiceState:
    cfg = load_config(config_path).raw
    validate_config(cfg)
    configure_logging(level=str(cfg["monitoring"]["log_level"]))

    state = _build_clean_state(cfg)
    should_restore = bool(cfg.get("state", {}).get("restore_on_startup", True))
    if allow_restore is not None:
        should_restore = bool(allow_restore)
    store = state.snapshot_store
    if store is None or not should_restore:
        return state

    try:
        payload = store.load()
        if payload is None:
            return _with_new_version(state)
        restore_snapshot_payload(state, payload)
    except Exception as ex:  # noqa: BLE001
        # Start over instead of running on state that may be half loaded.
        state.logger.error("state_restore_failed", error=str(ex), snapshot_path=store.path)
        m.ERRORS_TOTAL.labels(component="snapshot").inc()
        try:
            store.set_aside()
        except OSError as move_error:
            state.logger.error("snapshot_set_aside_failed", error=str(move_error))
        return _with_new_version(_build_clean_state(cfg))

    _with_new_version(state)
    state.runtime.restored = True
    state.runtime.restored_at_unix = time.time()
    m.CURRENT_THRESHOLD.set(float(state.threshold.threshold))
    m.MODEL_READY.set(float(state.scorer.ready))
    m.MODEL_VERSION.set(state.models.live_version)
    m.LAST_SNAPSHOT_TIMESTAMP.set(float(state.runtime.last_snapshot_unix or 0.0))
    state.logger.info("state_restored", snapshot_path=store.path, model_ready=state.scorer.ready)
    return state


def _with_new_version(state: ServiceState) -> ServiceState:
    """Events of earlier models are kept, so a new model needs a number that none of them had."""
    with contextlib.suppress(FeedbackStoreError):  # Already logged.
        state.models.continue_after(state.feedback.last_model_version())
    m.MODEL_VERSION.set(state.models.live_version)
    return state


def _build_clean_state(cfg: dict[str, Any]) -> ServiceState:
    logger = structlog.get_logger()

    # Featurizer
    use_case = UseCase.model_validate(cfg["events"])
    fcfg = cfg["feature_engineering"]
    store = EntityWindowStore(
        WindowConfig(
            window_seconds=int(fcfg["window_seconds"]),
            max_events_per_entity=int(fcfg["max_events_per_entity"]),
            max_entities=int(fcfg.get("max_entities", 200_000)),
            numbers=tuple(use_case.numbers),
            counted=tuple(use_case.counted),
        )
    )
    featurizer = Featurizer(
        store=store,
        enabled_features=list(fcfg["features"]),
        categories=list(use_case.categories),
    )

    # Model scorer
    mcfg = cfg["model"]

    def new_scorer() -> ModelScorer:
        return ModelScorer(
            model_type=str(mcfg["type"]),
            enabled_features=list(fcfg["features"]),
            warmup_events=int(mcfg["warmup_events"]),
            iforest_params=mcfg.get("isolation_forest", {}),
        )

    models = ShadowModel(new_scorer(), new_scorer, ShadowConfig(**cfg.get("shadow_model", {})))

    # Drift
    dcfg = cfg["drift"]
    drift = DriftMonitor(
        cfg=DriftConfig(
            reference_window_events=int(dcfg["reference_window_events"]),
            current_window_events=int(dcfg["current_window_events"]),
            window_size=int(dcfg.get("window_size", dcfg["current_window_events"])),
            evaluation_interval=int(dcfg.get("evaluation_interval", 100)),
            check_interval_events=int(dcfg.get("check_interval_events", 200)),
            periodic_expensive_checks_enabled=bool(
                dcfg.get("periodic_expensive_checks_enabled", True)
            ),
            min_samples=int(dcfg["min_samples"]),
            feature_ks_p=float(dcfg["feature_checks"]["ks_pvalue_threshold"]),
            feature_psi=float(dcfg["feature_checks"]["psi_threshold"]),
            pred_ks_p=float(dcfg["prediction_checks"]["ks_pvalue_threshold"]),
            pred_psi=float(dcfg["prediction_checks"]["psi_threshold"]),
            threshold_method=str(dcfg.get("threshold_method", "adaptive")),
            threshold_k=float(dcfg.get("threshold_k", 2.0)),
            fixed_score_threshold=float(dcfg.get("fixed_score_threshold", 1.0)),
            feature_vote_fraction=float(dcfg.get("feature_vote_fraction", 0.30)),
            smoothing_consecutive=int(dcfg.get("smoothing_consecutive", 3)),
            alert_cooldown_events=int(dcfg.get("alert_cooldown_events", 300)),
            score_weight_psi=float(dcfg.get("score_weights", {}).get("psi", 0.5)),
            score_weight_ks=float(dcfg.get("score_weights", {}).get("ks", 0.3)),
            score_weight_pred=float(dcfg.get("score_weights", {}).get("prediction", 0.2)),
            baseline_min_evals=int(dcfg.get("baseline_min_evals", 20)),
            mean_shift_z_threshold=float(dcfg.get("mean_shift_z_threshold", 2.5)),
            feature_threshold_k=float(dcfg.get("feature_threshold_k", 1.5)),
            adaptive_score_quantile=float(dcfg.get("adaptive_score_quantile", 0.90)),
            feature_alert_score_threshold=float(dcfg.get("feature_alert_score_threshold", 0.85)),
            norm_cap=float(dcfg.get("norm_cap", 3.0)),
            warning_enter_mult=float(dcfg.get("warning_enter_mult", 1.0)),
            warning_exit_mult=float(dcfg.get("warning_exit_mult", 0.8)),
            critical_enter_mult=float(dcfg.get("critical_enter_mult", 1.2)),
            critical_exit_mult=float(dcfg.get("critical_exit_mult", 1.0)),
            warning_vote_fraction=float(dcfg.get("warning_vote_fraction", 0.30)),
            critical_vote_fraction=float(dcfg.get("critical_vote_fraction", 0.50)),
            warning_consecutive=int(dcfg.get("warning_consecutive", 1)),
            critical_consecutive=int(dcfg.get("critical_consecutive", 2)),
            adwin_enabled=bool(dcfg["prediction_checks"]["adwin"]["enabled"]),
            adwin_delta=float(dcfg["prediction_checks"]["adwin"]["delta"]),
            raw_inputs=RawInputConfig(**dcfg.get("raw_inputs", {})),
            # Everything that is not set for small drift is the same as for raw inputs.
            small_drift=RawInputConfig(
                **{**dcfg.get("raw_inputs", {}), "enabled": False, **dcfg.get("small_drift", {})}
            ),
        ),
        feature_names=list(fcfg["features"]),
    )

    # Threshold controller
    acfg = cfg["adaptation"]
    threshold = ThresholdController(
        AdaptationConfig(
            enabled=bool(acfg["enabled"]),
            target_anomaly_rate=float(acfg["target_anomaly_rate"]),
            initial_threshold=float(acfg["initial_threshold"]),
            min_threshold=float(acfg["min_threshold"]),
            max_threshold=float(acfg["max_threshold"]),
            max_step=float(acfg["max_step"]),
            cooldown_seconds=int(acfg["cooldown_seconds"]),
            min_history=int(acfg.get("min_history", 200)),
            history_window_size=int(acfg.get("history_window_size", 2000)),
            update_interval_events=int(acfg.get("recompute_interval_events", acfg.get("update_interval_events", 1))),
            audit_log_min_delta=float(acfg.get("audit_log_min_delta", 0.0)),
            audit_log_cooldown_seconds=float(acfg.get("audit_log_cooldown_seconds", 0.0)),
            adapt_during_drift=bool(acfg.get("adapt_during_drift", False)),
            rate_feedback_enabled=bool(acfg.get("rate_feedback_enabled", False)),
            target_tolerance_abs=float(acfg.get("target_tolerance_abs", 0.0)),
        )
    )

    # Alerts
    sink = os.path.join("data", "processed", "snapshots", "alerts.jsonl")
    alerts = AlertStore(
        max_size=int(cfg["monitoring"]["alert_buffer_size"]),
        sink_path=sink,
        dedupe_size=int(cfg.get("streaming", {}).get("idempotency", {}).get("dedupe_cache_size", 200000)),
        max_sink_bytes=int(cfg["monitoring"].get("alert_sink_max_bytes", 50_000_000)),
    )

    snapshot_store: SnapshotStore | None = None
    if bool(cfg.get("state", {}).get("snapshot", {}).get("enabled", True)):
        path = str(cfg.get("state", {}).get("snapshot", {}).get("path", "data/processed/state/snapshot.json"))
        snapshot_store = SnapshotStore(path=path)

    def feedback_failed(error: Exception) -> None:
        m.ERRORS_TOTAL.labels(component="feedback").inc()
        logger.error("feedback_store_failed", error=str(error))

    feedback_path = None
    if snapshot_store is not None:
        feedback_path = os.path.splitext(snapshot_store.path)[0] + ".feedback.db"
    feedback = FeedbackStore(
        FeedbackConfig(path=feedback_path, **cfg.get("feedback", {})), on_error=feedback_failed
    )

    runtime = _build_runtime(cfg)

    # Initialize metrics state
    m.CURRENT_THRESHOLD.set(float(threshold.threshold))
    m.DROP_RATE.set(0.0)
    state = ServiceState(
        config=cfg,
        use_case=use_case,
        featurizer=featurizer,
        models=models,
        feedback=feedback,
        drift=drift,
        threshold=threshold,
        alerts=alerts,
        logger=logger,
        runtime=runtime,
        snapshot_store=snapshot_store,
    )
    _record_queue_depth(state, 0)
    m.PROCESSING_LAG_SECONDS.set(0.0)
    m.MAX_PROCESSING_LAG_SECONDS.set(0.0)
    m.MODEL_READY.set(0.0)
    m.MODEL_VERSION.set(models.live_version)
    return state


async def save_feedback(
    state: ServiceState, labels: dict[str, bool], actor: str
) -> tuple[list[dict[str, Any]], list[str]]:
    """Save which events were a problem. Returns the events found, and the ids that are unknown."""
    state.feedback.flush()
    found, unknown = await asyncio.to_thread(state.feedback.label, labels, actor)
    state.alerts.confirm({label["event_id"]: label["is_fraud"] for label in found if label["was_flagged"]})
    for label in found:
        if label["is_new"]:
            m.FEEDBACK_TOTAL.labels(
                is_fraud=str(label["is_fraud"]).lower(), was_flagged=str(label["was_flagged"]).lower()
            ).inc()
    state.logger.info(
        "admin_action",
        audit_type="admin",
        action="feedback",
        actor=actor,
        saved=len(found),
        frauds=sum(label["is_fraud"] for label in found),
        unknown=len(unknown),
    )
    return found, unknown


async def train_shadow_model(
    state: ServiceState, kind: Literal["anomaly", "fraud"] = "anomaly"
) -> None:
    """Train in another thread, so that scoring goes on.

    anomaly: learn what is usual from recent events. fraud: learn from POST /feedback.
    """
    models = state.models
    if models.training:
        raise ModelActionError("training is already running")

    def train_fraud_model() -> Scorer:
        numeric = [*state.featurizer.enabled_features, *(["hour"] if state.use_case.use_hour else [])]
        categorical = state.featurizer.categories
        data = state.feedback.training_data(required=[*numeric, *categorical])
        return train_and_test(data, numeric, categorical, state.feedback.cfg.min_frauds)

    models.training = True
    try:
        if kind == "fraud":
            state.feedback.flush()
            scorer: Scorer = await asyncio.to_thread(train_fraud_model)
        else:
            scorer = await asyncio.to_thread(models.fit_anomaly_model, models.training_data())
    finally:
        models.training = False
    models.start_shadow(scorer)


def promote_shadow_model(state: ServiceState) -> None:
    """Use the shadow model from now on. Calling this again goes back to the old one."""
    shadow_scores = state.models.shadow_scores()
    state.models.promote()
    state.threshold.switch_scores(shadow_scores)
    state.drift.rescore(lambda rows: [score for score, _ in state.scorer.score_batch(rows)])
    m.MODEL_VERSION.set(state.models.live_version)
    m.CURRENT_THRESHOLD.set(float(state.threshold.threshold))


def _record_history(state: ServiceState) -> None:
    now = time.time()
    if not state.history.is_due(now):
        return
    drift = state.drift.state
    lag = _recent_lags(state)
    state.history.add(
        now,
        processed_events_total=state.runtime.processed_events_total,
        model_version=state.models.live_version,
        model_kind=state.scorer.kind,
        anomaly_rate=state.threshold.anomaly_rate(),
        threshold=float(state.threshold.threshold),
        drift_active=bool(drift.drift_active),
        drift_score=float(drift.drift_score),
        processing_lag_p95_seconds=float(np.percentile(lag, 95)) if len(lag) else 0.0,
    )


def _severity(score: float, threshold: float) -> str:
    if score >= min(0.99, threshold + 0.10):
        return "high"
    if score >= min(0.95, threshold + 0.05):
        return "medium"
    return "low"


def _finalize_scored_event(
    state: ServiceState,
    e: BaseEvent,
    row: Row,
    score: float,
    raw: float,
    *,
    ingest_wall_ts: float | None = None,
) -> dict[str, Any]:
    timings_ms: dict[str, float] = {
        "feature_engineering": 0.0,
        "scoring": 0.0,
        "drift_adwin": 0.0,
        "drift_ks_psi": 0.0,
        "adaptation": 0.0,
        "snapshotting": 0.0,
        "logging_metrics": 0.0,
    }
    drift_t0 = time.perf_counter()
    with m.DRIFT_LATENCY.time():
        drift_state = state.drift.update(feats=row, score=score, ts=e.ts, raw=e.model_dump())
    _ = (time.perf_counter() - drift_t0) * 1000.0
    timings_ms["drift_adwin"] = float(drift_state.adwin_time_ms)
    timings_ms["drift_ks_psi"] = float(drift_state.expensive_checks_time_ms)

    old_thr = float(state.threshold.threshold)
    adapt_t0 = time.perf_counter()
    new_thr = state.threshold.update(score=score, ts=e.ts, drift_active=drift_state.drift_active)
    timings_ms["adaptation"] = (time.perf_counter() - adapt_t0) * 1000.0
    if old_thr != float(new_thr) and state.threshold.should_audit_log_change(
        old_thr, float(new_thr), e.ts
    ) and _should_sample_threshold_log(state, e.event_id):
        log_t0 = time.perf_counter()
        # Why: threshold movements are operationally sensitive and must be auditable.
        state.logger.info(
            "threshold_changed",
            audit_type="threshold_change",
            actor="controller",
            reason="target_anomaly_rate_control",
            old_threshold=old_thr,
            new_threshold=float(new_thr),
            event_id=e.event_id,
        )
        timings_ms["logging_metrics"] += (time.perf_counter() - log_t0) * 1000.0

    metrics_t0 = time.perf_counter()
    m.CURRENT_THRESHOLD.set(float(new_thr))
    m.ANOMALY_RATE.set(float(state.threshold.anomaly_rate()))
    m.DRIFT_ACTIVE.set(1.0 if drift_state.drift_active else 0.0)
    m.SMALL_DRIFT_ACTIVE.set(1.0 if drift_state.small_drift_active else 0.0)
    m.TRACKED_ENTITIES.set(len(state.featurizer.store))
    if drift_state.adwin_detected:
        m.ADWIN_DETECTIONS_TOTAL.inc()
    if drift_state.drift_evaluated:
        m.DRIFT_SCORE.set(drift_state.drift_score)
        m.DRIFT_SCORE_THRESHOLD.set(drift_state.drift_threshold)
        for feature, stats in drift_state.feature_stats.items():
            for s in stats:
                m.FEATURE_DRIFT_VALUE.labels(feature=feature, detector=s.kind).set(s.value)
        for name, stats in drift_state.raw_stats.items():
            for s in stats:
                m.FEATURE_DRIFT_VALUE.labels(feature=f"raw_{name}", detector=s.kind).set(s.value)
                m.DRIFT_CHECK_TRIGGERED.labels(check=f"{name}:{s.kind}").set(float(s.triggered))
        m.DRIFT_CHECK_TRIGGERED.labels(check="window_features").set(
            float("window_features" in drift_state.drift_reasons)
        )

    _apply_processing_lag(state, e.ts, ingest_wall_ts)

    is_anom = score >= new_thr
    reasons: list[dict[str, Any]] = []
    if is_anom:
        window_seconds = float(state.config["feature_engineering"]["window_seconds"])
        reasons = explain(state.scorer, row, float(new_thr), window_seconds, state.use_case)
        sev = _severity(score, new_thr)
        alert = Alert(
            alert_id=stable_id("alert", e.event_id, e.ts, score),
            ts=e.ts,
            entity_id=e.entity_id,
            event_id=e.event_id,
            score=float(score),
            threshold=float(new_thr),
            severity=sev,  # type: ignore[arg-type]
            reason=summary(reasons),
            reasons=reasons,
            learn=e.learn,
            drift_state=drift_state.to_dict(),
            metadata={name: getattr(e, name) for name in state.use_case.categories},
        )
        state.alerts.add(alert)
        m.ALERTS_EMITTED.labels(severity=sev).inc()
    if e.learn:
        state.feedback.remember(
            e.event_id, e.ts, float(score), bool(is_anom), state.models.live_version, row
        )

    if drift_state.drift_evaluated:
        m.DRIFT_ALERT_TOTAL.inc()
        if drift_state.drift_active:
            m.DRIFT_ALERT_POSITIVE_TOTAL.inc()
        if drift_state.drift_fixed_active:
            m.DRIFT_ALERT_FIXED_POSITIVE_TOTAL.inc()

    # Only test data says whether drift was real. Without labels, every detection in production
    # would be counted as a false alarm.
    if drift_state.drift_evaluated and not is_production(state.config):
        gt_drift = int(bool(e.drift_tag))
        if gt_drift:
            m.DRIFT_TRUE_LABEL_TOTAL.inc()
            if drift_state.drift_active:
                m.DRIFT_TRUE_POSITIVE_TOTAL.inc()
        elif drift_state.drift_active:
            m.DRIFT_FALSE_POSITIVE_TOTAL.inc()

        tp = float(m.DRIFT_TRUE_POSITIVE_TOTAL._value.get())
        fp = float(m.DRIFT_FALSE_POSITIVE_TOTAL._value.get())
        true_labels = float(m.DRIFT_TRUE_LABEL_TOTAL._value.get())
        precision = tp / (tp + fp) if (tp + fp) else 0.0
        recall = tp / true_labels if true_labels else 0.0
        m.DRIFT_PRECISION_GAUGE.set(precision)
        m.DRIFT_RECALL_GAUGE.set(recall)
    m.update_resource_usage_metrics()
    timings_ms["logging_metrics"] += (time.perf_counter() - metrics_t0) * 1000.0

    state.runtime.processed_events_total += 1
    _record_history(state)
    snapshot_t0 = time.perf_counter()
    _try_snapshot(state)
    timings_ms["snapshotting"] = (time.perf_counter() - snapshot_t0) * 1000.0

    return {
        "status": "scored",
        "event_id": e.event_id,
        "score": float(score),
        "model_version": state.models.live_version,
        "threshold": float(new_thr),
        "is_anomaly": bool(is_anom),
        "reasons": [r["text"] for r in reasons],
        "drift_active": bool(drift_state.drift_active),
        "drift_fixed_active": bool(drift_state.drift_fixed_active),
        "drift_warning_active": bool(drift_state.drift_warning_active),
        "drift_evaluated": bool(drift_state.drift_evaluated),
        "drift_reasons": list(drift_state.drift_reasons),
        "small_drift_active": bool(drift_state.small_drift_active),
        "small_drift_reasons": list(drift_state.small_drift_reasons),
        "drift_score": float(drift_state.drift_score),
        "drift_threshold": float(drift_state.drift_threshold),
        "drift_vote_ratio": float(drift_state.vote_ratio),
        "drift_psi_component": float(drift_state.psi_component),
        "drift_ks_component": float(drift_state.ks_component),
        "drift_prediction_component": float(drift_state.prediction_component),
        "drift_feature_scores": {
            k: {s.kind: float(s.value) for s in stats}
            for k, stats in drift_state.feature_stats.items()
        },
        "raw_score": float(raw),
        "processing_lag_seconds": float(
            max(0.0, time.time() - ingest_wall_ts) if ingest_wall_ts is not None else max(0.0, time.time() - e.ts)
        ),
        "queue_depth": float(m.QUEUE_DEPTH._value.get()),
        "timings_ms": timings_ms,
    }


def _in_burn_in(state: ServiceState, e: BaseEvent) -> bool:
    """True while the feature windows are still filling. Call exactly once per event.

    Why: window counts and sums ramp up from zero after a cold start. Fitting the model and the
    drift reference on that ramp makes normal traffic look like drift later. The same ramp
    happens after a gap in traffic, such as an outage or downtime between restarts, so a long
    gap starts burn-in again.
    """
    fcfg = state.config["feature_engineering"]
    window_s = float(fcfg["window_seconds"])
    burn_in = fcfg.get("burn_in_seconds")
    burn_in_s = window_s if burn_in is None else float(burn_in)
    max_gap = fcfg.get("max_gap_seconds")
    max_gap_s = window_s / 2.0 if max_gap is None else float(max_gap)

    run, ts = state.runtime, float(e.ts)
    if run.last_event_ts is None:
        run.burn_in_start_ts = ts
        run.burn_in_done = state.scorer.ready
    elif ts - run.last_event_ts > max_gap_s:
        run.burn_in_start_ts = ts
        run.burn_in_done = False
    # Late events must not move the clock back.
    run.last_event_ts = ts if run.last_event_ts is None else max(run.last_event_ts, ts)
    if not run.burn_in_done and run.burn_in_start_ts is not None:
        run.burn_in_done = run.last_event_ts - run.burn_in_start_ts >= burn_in_s
    return not run.burn_in_done


def is_from_the_future(state: ServiceState, e: BaseEvent) -> bool:
    """True if the timestamp is too far ahead of the clock.

    Why: windows are evicted by event time, so one bad timestamp (for example milliseconds
    instead of seconds) would wipe the feature state of every entity.
    """
    ingestion = state.config.get("streaming", {}).get("ingestion", {})
    if float(e.ts) <= time.time() + float(ingestion.get("max_future_skew_seconds", 300.0)):
        return False
    m.REJECTED_EVENTS_TOTAL.labels(reason="future_timestamp").inc()
    return True


async def process_event(
    state: ServiceState,
    e: BaseEvent,
    source: str = "stream",
    *,
    ingest_wall_ts: float | None = None,
) -> dict[str, Any]:
    """Single-event pipeline. Used by both stream runner and API /score."""
    if source in {"stream", "api"} and _is_duplicate(state, e.event_id, source=source):
        return {"status": "duplicate", "event_id": e.event_id}

    m.EVENTS_INGESTED.labels(source=source).inc()
    with m.FEATURE_LATENCY.time():
        feature_t0 = time.perf_counter()
        feats = state.featurizer.ingest_and_featurize(e)
        feature_ms = (time.perf_counter() - feature_t0) * 1000.0

    if source in {"stream", "api"}:
        _mark_seen(state, e.event_id)

    burn_in = _in_burn_in(state, e)
    if burn_in or not state.scorer.ready:
        if not burn_in:
            state.scorer.warmup_update(feats)
            m.MODEL_READY.set(float(state.scorer.ready))
        state.runtime.processed_events_total += 1
        _try_snapshot(state)
        return {"status": "warming_up", "event_id": e.event_id, "timings_ms": {"feature_engineering": feature_ms, "scoring": 0.0, "drift_adwin": 0.0, "drift_ks_psi": 0.0, "adaptation": 0.0, "snapshotting": 0.0, "logging_metrics": 0.0}}

    row = state.featurizer.with_context(feats, e)
    with m.SCORE_LATENCY.time():
        score_t0 = time.perf_counter()
        score, raw = state.scorer.score(row)
        score_ms = (time.perf_counter() - score_t0) * 1000.0
    m.EVENTS_SCORED.inc()
    state.models.observe([e.event_id], [row], [score])
    out = _finalize_scored_event(
        state=state,
        e=e,
        row=row,
        score=score,
        raw=raw,
        ingest_wall_ts=ingest_wall_ts,
    )
    out["timings_ms"]["feature_engineering"] = feature_ms
    out["timings_ms"]["scoring"] = score_ms
    return out


async def process_events_batch(
    state: ServiceState,
    events: list[BaseEvent],
    source: str = "stream",
    *,
    ingest_wall_ts: list[float] | None = None,
) -> list[dict[str, Any]]:
    """Batch pipeline path with vectorized model scoring."""
    if not events:
        return []

    feats_batch: list[dict[str, float] | None] = [None for _ in events]
    outputs: list[dict[str, Any] | None] = [None for _ in events]

    for i, e in enumerate(events):
        if source in {"stream", "api"} and _is_duplicate(state, e.event_id, source=source):
            outputs[i] = {"status": "duplicate", "event_id": e.event_id}
            continue
        m.EVENTS_INGESTED.labels(source=source).inc()
        with m.FEATURE_LATENCY.time():
            feature_t0 = time.perf_counter()
            feats_batch[i] = state.featurizer.ingest_and_featurize(e)
            feature_ms = (time.perf_counter() - feature_t0) * 1000.0
        if outputs[i] is None:
            outputs[i] = {"timings_ms": {"feature_engineering": feature_ms, "scoring": 0.0, "drift_adwin": 0.0, "drift_ks_psi": 0.0, "adaptation": 0.0, "snapshotting": 0.0, "logging_metrics": 0.0}}
        if source in {"stream", "api"}:
            _mark_seen(state, e.event_id)

    score_indices: list[int] = []
    score_rows: list[Row] = []
    for i, feats in enumerate(feats_batch):
        if feats is None:
            continue
        burn_in = _in_burn_in(state, events[i])
        if burn_in or not state.scorer.ready:
            if not burn_in:
                state.scorer.warmup_update(feats)
                m.MODEL_READY.set(float(state.scorer.ready))
            state.runtime.processed_events_total += 1
            outputs[i] = {"status": "warming_up", "event_id": events[i].event_id, "timings_ms": outputs[i]["timings_ms"] if outputs[i] else {"feature_engineering": 0.0, "scoring": 0.0, "drift_adwin": 0.0, "drift_ks_psi": 0.0, "adaptation": 0.0, "snapshotting": 0.0, "logging_metrics": 0.0}}
            continue
        score_indices.append(i)
        score_rows.append(state.featurizer.with_context(feats, events[i]))

    if score_rows:
        with m.SCORE_LATENCY.time():
            score_t0 = time.perf_counter()
            scored = state.scorer.score_batch(score_rows)
            batch_score_ms = (time.perf_counter() - score_t0) * 1000.0
        state.models.observe(
            [events[i].event_id for i in score_indices], score_rows, [score for score, _ in scored]
        )
        for rel_i, (score, raw) in enumerate(scored):
            i = score_indices[rel_i]
            m.EVENTS_SCORED.inc()
            outputs[i] = _finalize_scored_event(
                state=state,
                e=events[i],
                row=score_rows[rel_i],
                score=score,
                raw=raw,
                ingest_wall_ts=(ingest_wall_ts[i] if ingest_wall_ts and i < len(ingest_wall_ts) else None),
            )
            outputs[i]["timings_ms"]["feature_engineering"] = outputs[i].get("timings_ms", {}).get("feature_engineering", 0.0)
            outputs[i]["timings_ms"]["scoring"] = batch_score_ms / max(1, len(score_rows))

    return [o if o is not None else {"status": "warming_up"} for o in outputs]


async def process_source_with_backpressure(state: ServiceState, source: Any, *, is_kafka: bool = False) -> None:
    cfg = state.config
    scfg = cfg["streaming"]
    mb_cfg = scfg.get("micro_batch", {})
    micro = MicroBatchConfig(
        enabled=bool(mb_cfg.get("enabled", False)),
        batch_size=int(mb_cfg.get("batch_size", 128)),
        flush_ms=int(mb_cfg.get("flush_ms", 50)),
    )

    ingest_cfg = scfg.get("ingestion", {})
    queue_max = int(ingest_cfg.get("queue_max_size", 5000))
    overload_policy = str(ingest_cfg.get("overload_policy", "")).strip().lower()
    if not overload_policy:
        overload_policy = "drop" if bool(ingest_cfg.get("drop_on_overflow", False)) else "backpressure"
    if overload_policy not in {"backpressure", "drop"}:
        raise ValueError(f"Unsupported overload_policy: {overload_policy}")

    # None marks the end of the stream.
    queue: asyncio.Queue[QueueItem | None] = asyncio.Queue(maxsize=max(1, queue_max))

    def make_item(produced: Any) -> QueueItem:
        now = time.time()
        if not is_kafka:
            return QueueItem(event=produced, ingest_wall_ts=now)
        event, rec = produced
        return QueueItem(
            event=event,
            ingest_wall_ts=now,
            on_success=lambda: source.commit(rec),
            on_failure=lambda reason: source.dead_letter(rec, reason),
        )

    async def producer() -> None:
        async for produced in source.stream():
            state.runtime.offered_events_total += 1
            item = make_item(produced)
            if queue.full():
                if overload_policy == "drop":
                    _record_drop(state, queue.qsize())
                    continue
                m.QUEUE_OVERFLOW_TOTAL.labels(policy="backpressure").inc()
            await queue.put(item)
            _record_queue_depth(state, queue.qsize())
        await queue.put(None)

    async def next_batch() -> tuple[list[QueueItem], bool]:
        """Return the next items to process, and whether the stream has ended."""
        first = await queue.get()
        if first is None:
            return [], True
        batch = [first]
        if micro.enabled:
            deadline = time.perf_counter() + (micro.flush_ms / 1000.0)
            while len(batch) < max(1, micro.batch_size):
                try:
                    item = queue.get_nowait()
                except asyncio.QueueEmpty:
                    remaining = deadline - time.perf_counter()
                    if remaining <= 0:
                        break
                    await asyncio.sleep(min(remaining, 0.005))
                    continue
                if item is None:
                    return batch, True
                batch.append(item)
        return batch, False

    async def consumer() -> None:
        ended = False
        while not ended:
            batch, ended = await next_batch()
            _record_queue_depth(state, queue.qsize())
            if batch:
                await _process_items(state, batch)
            # Why: a busy queue never blocks, and would otherwise starve the API.
            await asyncio.sleep(0)

    state.logger.info("stream_started", source=scfg["source"], env=cfg["app"]["env"])
    try:
        if is_kafka:
            await source.start()
        state.runtime.stream_status = "running"
        m.STREAM_UP.set(1.0)
        # If one task fails, the group cancels the other, so nothing is left running unnoticed.
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(producer())
            tasks.create_task(consumer())
    finally:
        if is_kafka:
            await _stop_source(state, source)


async def _stop_source(state: ServiceState, source: Any) -> None:
    """Disconnect. A dead broker must neither block nor hide the reason for stopping."""
    try:
        await asyncio.wait_for(source.stop(), timeout=STOP_TIMEOUT_S)
    except Exception as ex:  # noqa: BLE001
        m.ERRORS_TOTAL.labels(component="stream").inc()
        state.logger.warning("source_stop_failed", error=str(ex) or type(ex).__name__)


async def _process_items(state: ServiceState, items: list[QueueItem]) -> None:
    """Process queued items, then acknowledge each one in order."""
    failures: dict[int, str] = {}
    work: list[tuple[int, BaseEvent, float]] = []
    for i, item in enumerate(items):
        if item.event is None:
            continue
        if is_from_the_future(state, item.event):
            failures[i] = "future_timestamp"
        else:
            work.append((i, item.event, item.ingest_wall_ts))

    try:
        if len(work) == 1:
            await process_event(state, work[0][1], source="stream", ingest_wall_ts=work[0][2])
        elif work:
            await process_events_batch(
                state, [w[1] for w in work], source="stream", ingest_wall_ts=[w[2] for w in work]
            )
    except Exception as ex:  # noqa: BLE001 - one bad event must not stop the stream.
        m.ERRORS_TOTAL.labels(component="stream").inc()
        state.logger.exception(
            "stream_process_error", error=str(ex), event_ids=[w[1].event_id for w in work][:10]
        )
        failures.update({i: f"processing_failed: {type(ex).__name__}" for i, _, _ in work})

    for i, item in enumerate(items):
        if i in failures and item.on_failure is not None:
            await item.on_failure(failures[i])
        if item.on_success is not None:
            await item.on_success()


async def run_stream_forever(
    state: ServiceState, *, initial_backoff_s: float = 1.0, max_backoff_s: float = 60.0
) -> None:
    """Run the configured source and restart it after failures, waiting longer each time."""
    backoff = initial_backoff_s
    while True:
        started = time.monotonic()
        state.runtime.stream_status = "starting"
        try:

            async def report(labels: dict[str, bool]) -> list[str]:
                try:
                    _, unknown = await save_feedback(state, labels, actor="stream")
                except FeedbackStoreError:  # Already logged. A broken disk must not stop the stream.
                    return list(labels)
                return unknown

            source, is_kafka = _build_source(state.config, report, state.runtime.last_event_ts)
            await process_source_with_backpressure(state, source, is_kafka=is_kafka)
            state.runtime.stream_status = "finished"
            state.logger.info("stream_finished")
            return
        except asyncio.CancelledError:
            state.runtime.stream_status = "stopped"
            raise
        except Exception as ex:  # noqa: BLE001
            while isinstance(ex, ExceptionGroup):
                ex = ex.exceptions[0]  # The task group wraps the actual error.
            state.runtime.stream_status = "failed"
            m.ERRORS_TOTAL.labels(component="stream").inc()
            m.STREAM_RESTARTS_TOTAL.inc()
            if time.monotonic() - started > max_backoff_s:
                backoff = initial_backoff_s
            state.logger.exception("stream_failed", error=repr(ex), retry_in_seconds=backoff)
        finally:
            m.STREAM_UP.set(0.0)
        await asyncio.sleep(backoff)
        backoff = min(max_backoff_s, backoff * 2.0)


async def run_stream_processor(config_path: str | None = None) -> None:
    """Run only the stream, without the API, until it ends or the process is told to stop."""
    state = build_state(config_path=config_path)
    check_production_safety(state.config, serves_api=False)
    task = asyncio.create_task(run_stream_forever(state))
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):  # Windows. Ctrl+C still cancels the task there.
            loop.add_signal_handler(sig, task.cancel)
    try:
        await task
    except asyncio.CancelledError:
        state.logger.info("stream_stopped")
    finally:
        save_final_snapshot(state)


def state_view(state: ServiceState) -> dict[str, Any]:
    lags = _recent_lags(state)
    return {
        "model_ready": bool(state.scorer.ready),
        "model_version": state.models.live_version,
        "model_kind": state.scorer.kind,
        "burn_in_done": bool(state.runtime.burn_in_done),
        "stream_status": state.runtime.stream_status,
        "tracked_entities": len(state.featurizer.store),
        "processed_events_total": int(state.runtime.processed_events_total),
        "features": len(state.featurizer.enabled_features),
        "frauds_needed_to_train": int(state.feedback.cfg.min_frauds),
        "target_anomaly_rate": float(state.threshold.cfg.target_anomaly_rate),
        "drift_score_threshold": float(state.drift.state.drift_threshold),
        "threshold": float(state.threshold.threshold),
        "adaptation_frozen": bool(state.threshold.is_frozen),
        "adaptation_freeze_reason": state.threshold.stats().get("freeze_reason", ""),
        "drift_active": bool(state.drift.state.drift_active),
        "drift_warning_active": bool(state.drift.state.drift_warning_active),
        "drift_score": float(state.drift.state.drift_score),
        "drift_reasons": list(state.drift.state.drift_reasons),
        "small_drift_active": bool(state.drift.state.small_drift_active),
        "small_drift_reasons": list(state.drift.state.small_drift_reasons),
        "anomaly_rate": float(state.threshold.anomaly_rate()),
        "anomaly_rate_recent": float(state.threshold.anomaly_rate()),
        "queue_depth": float(m.QUEUE_DEPTH._value.get()),
        "queue_depth_p95": float(
            np.percentile(np.asarray(list(state.runtime.queue_depth_samples), dtype=float), 95)
            if state.runtime.queue_depth_samples
            else 0.0
        ),
        "processing_lag_seconds": float(m.PROCESSING_LAG_SECONDS._value.get()),
        "processing_lag_p50_seconds": float(np.percentile(lags, 50)) if len(lags) else 0.0,
        "processing_lag_p95_seconds": float(np.percentile(lags, 95)) if len(lags) else 0.0,
        "max_processing_lag_seconds": float(m.MAX_PROCESSING_LAG_SECONDS._value.get()),
        "dropped_events_total": int(state.runtime.dropped_events_total),
        "drop_rate": float(state.runtime.dropped_events_total / max(1, state.runtime.offered_events_total)),
        "duplicate_events_total": int(state.runtime.duplicate_events_total),
        "restored": bool(state.runtime.restored),
        "restored_state": bool(state.runtime.restored),
        "restored_at_unix": state.runtime.restored_at_unix,
        "last_snapshot_unix": state.runtime.last_snapshot_unix,
        "last_snapshot_time": state.runtime.last_snapshot_unix,
    }
