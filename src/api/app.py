# No "from __future__ import annotations" here: FastAPI could not find the event class made below.
import asyncio
import contextlib
import hmac
import os
import time
from collections.abc import AsyncIterator
from typing import Literal

import uvicorn
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from starlette.responses import FileResponse, Response

from src.api.middleware import RateLimiter, RequestLimitsMiddleware
from src.feedback.store import FeedbackStoreError
from src.models.errors import ModelActionError
from src.monitoring import metrics as m
from src.schemas.event_schema import BaseEvent
from src.schemas.feedback_schema import FeedbackRequest
from src.streaming.runner import (
    ServiceState,
    build_state,
    is_from_the_future,
    process_event,
    promote_shadow_model,
    run_stream_forever,
    save_final_snapshot,
    state_view,
    train_shadow_model,
)
from src.utils.config_schema import admin_api_key, check_production_safety, client_api_key


def _matches(given: str | None, expected: str) -> bool:
    # Constant-time comparison, so response times do not reveal the key.
    return bool(expected) and hmac.compare_digest((given or "").encode(), expected.encode())


def _require_admin_key(state: ServiceState, api_key: str | None) -> None:
    expected = admin_api_key(state.config)
    if not expected:
        raise HTTPException(status_code=503, detail="admin_api_key_not_configured")
    if not _matches(api_key, expected):
        raise HTTPException(status_code=401, detail="unauthorized")


def create_app(config_path: str | None = None) -> FastAPI:
    state = build_state(config_path=config_path)
    check_production_safety(state.config)
    api_cfg = state.config["api"]
    require_key = bool(state.config["security"].get("require_api_key", False))

    @contextlib.asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        task: asyncio.Task[None] | None = None
        if bool(api_cfg.get("start_background_stream", False)):
            task = asyncio.create_task(run_stream_forever(state))
        try:
            yield
        finally:
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            save_final_snapshot(state)

    app = FastAPI(
        title="realtime-ml-drift",
        version="0.1.0",
        lifespan=lifespan,
        # The API description is only useful to someone who can call the API.
        openapi_url=None if require_key else "/openapi.json",
    )
    app.state.service = state  # type: ignore[attr-defined]

    app.add_middleware(
        RequestLimitsMiddleware,
        limiter=RateLimiter(int(api_cfg.get("max_requests_per_minute_per_ip", 1200))),
        max_body_bytes=int(api_cfg.get("max_request_bytes", 131072)),
    )
    # The bundled dashboard is served from the same origin and needs no CORS.
    origins = list(api_cfg.get("cors_allowed_origins", []))
    if origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=origins,
            allow_methods=["GET", "POST"],
            allow_headers=["content-type", "x-api-key", "x-admin-actor"],
        )

    @app.exception_handler(RequestValidationError)
    async def invalid_request(_request: Request, exc: RequestValidationError) -> JSONResponse:
        # The default handler repeats the input, which fails for infinity and echoes user data.
        errors = [{k: e[k] for k in ("type", "loc", "msg")} for e in exc.errors()]
        return JSONResponse({"detail": errors}, status_code=422)

    @app.exception_handler(FeedbackStoreError)
    async def feedback_unavailable(_request: Request, _exc: FeedbackStoreError) -> JSONResponse:
        return JSONResponse({"detail": "feedback_store_unavailable"}, status_code=503)

    async def client_key(x_api_key: str | None = Header(default=None)) -> None:
        if not require_key:
            return
        if _matches(x_api_key, client_api_key()) or _matches(x_api_key, admin_api_key(state.config)):
            return
        raise HTTPException(status_code=401, detail="unauthorized")

    # The fields of an event depend on the use case.
    Event = state.use_case.event_model()  # noqa: N806

    async def handle_event(e: BaseEvent) -> dict:
        if is_from_the_future(state, e):
            raise HTTPException(status_code=422, detail="ts_is_in_the_future_use_unix_seconds")
        return await process_event(state, e, source="api", ingest_wall_ts=time.time())

    @app.get("/health")
    async def health() -> dict:
        return {
            "status": "ok",
            "model_ready": bool(state.scorer.ready),
            "env": str(state.config["app"]["env"]),
            "restored": bool(state.runtime.restored),
            "restored_state": bool(state.runtime.restored),
            "last_snapshot_unix": state.runtime.last_snapshot_unix,
            "last_snapshot_time": state.runtime.last_snapshot_unix,
        }

    @app.get("/health/live")
    async def live() -> dict:
        return {"status": "ok"}

    @app.get("/health/ready")
    async def ready() -> JSONResponse:
        """503 while the configured stream is down.

        Warm-up does not count as unready: the model warms up on traffic, so holding traffic
        back would keep it cold forever.
        """
        stream_expected = bool(api_cfg.get("start_background_stream", False))
        ok = not stream_expected or state.runtime.stream_status in ("running", "finished")
        return JSONResponse(
            {
                "status": "ready" if ok else "not_ready",
                "stream_status": state.runtime.stream_status,
                "model_ready": bool(state.scorer.ready),
            },
            status_code=200 if ok else 503,
        )

    @app.get("/state", dependencies=[Depends(client_key)])
    async def get_state() -> dict:
        return state_view(state)

    @app.get("/history", dependencies=[Depends(client_key)])
    async def history() -> list[dict]:
        """Key figures of the last half hour, one sample every two seconds with traffic."""
        return state.history.samples()

    @app.get("/use_case", dependencies=[Depends(client_key)])
    async def use_case() -> dict:
        """What the events are about: their fields, and what to call things."""
        hidden = {"example", "examples", "example_count"}
        described = state.use_case.model_dump()
        for part in ("numbers", "categories", "ids"):
            for field in described[part].values():
                for name in hidden & set(field):
                    del field[name]
        return {"name": str(state.config["use_case"]), **described}

    @app.post("/score", dependencies=[Depends(client_key)])
    async def score(e: Event) -> dict:
        return await handle_event(e)

    @app.post("/predict", dependencies=[Depends(client_key)])
    async def predict(e: Event) -> dict:
        return await handle_event(e)

    @app.post("/detect_drift", dependencies=[Depends(client_key)])
    async def detect_drift(e: Event) -> dict:
        out = await handle_event(e)
        return {
            "status": str(out.get("status", "unknown")),
            "event_id": str(out.get("event_id", "")),
            "drift_active": bool(out.get("drift_active", False)),
            "drift_reasons": list(out.get("drift_reasons", [])),
            "is_anomaly": bool(out.get("is_anomaly", False)),
            "score": float(out.get("score", 0.0)),
            "threshold": float(out.get("threshold", 0.0)),
        }

    @app.post("/admin/freeze_adaptation")
    async def freeze_adaptation(
        x_api_key: str | None = Header(default=None),
        x_admin_actor: str | None = Header(default=None),
        reason: str = Query(default="manual_freeze"),
    ) -> dict:
        _require_admin_key(state, x_api_key)
        state.threshold.freeze("admin")
        m.ADMIN_ACTIONS_TOTAL.labels(action="freeze_adaptation", result="success").inc()
        actor = x_admin_actor or "unknown"
        state.logger.info(
            "admin_action",
            audit_type="admin",
            action="freeze_adaptation",
            actor=actor,
            reason=reason,
        )
        return {"status": "ok", "adaptation_frozen": True, "actor": actor, "reason": reason}

    @app.post("/admin/unfreeze_adaptation")
    async def unfreeze_adaptation(
        x_api_key: str | None = Header(default=None),
        x_admin_actor: str | None = Header(default=None),
        reason: str = Query(default="manual_unfreeze"),
    ) -> dict:
        _require_admin_key(state, x_api_key)
        state.threshold.unfreeze()
        state.runtime.lag_circuit_open = False
        m.ADMIN_ACTIONS_TOTAL.labels(action="unfreeze_adaptation", result="success").inc()
        actor = x_admin_actor or "unknown"
        state.logger.info(
            "admin_action",
            audit_type="admin",
            action="unfreeze_adaptation",
            actor=actor,
            reason=reason,
        )
        return {"status": "ok", "adaptation_frozen": False, "actor": actor, "reason": reason}

    @app.post("/admin/refresh_reference")
    async def refresh_reference(
        x_api_key: str | None = Header(default=None),
        x_admin_actor: str | None = Header(default=None),
        reason: str = Query(default="manual_reference_refresh"),
    ) -> dict:
        _require_admin_key(state, x_api_key)
        state.drift.refresh_reference()
        m.ADMIN_ACTIONS_TOTAL.labels(action="refresh_reference", result="success").inc()
        actor = x_admin_actor or "unknown"
        state.logger.info(
            "admin_action",
            audit_type="admin",
            action="refresh_reference",
            actor=actor,
            reason=reason,
        )
        return {"status": "ok", "reference_refreshed": True, "actor": actor, "reason": reason}

    def model_report() -> dict:
        return state.models.report(float(state.threshold.threshold), state.threshold.threshold_for)

    @app.get("/admin/model")
    async def get_model(x_api_key: str | None = Header(default=None)) -> dict:
        """Compare the model in use with the shadow model."""
        _require_admin_key(state, x_api_key)
        return model_report()

    @app.post("/admin/model/{action}")
    async def change_model(
        action: Literal["train", "promote", "discard"],
        x_api_key: str | None = Header(default=None),
        x_admin_actor: str | None = Header(default=None),
        reason: str = Query(default="manual_model_change"),
        kind: Literal["anomaly", "fraud"] = Query(default="anomaly"),
    ) -> dict:
        """train a shadow model, promote it (again: go back to the old model), or discard it.

        kind is for training only: "anomaly" learns from recent events, "fraud" from feedback.
        """
        _require_admin_key(state, x_api_key)
        actor = x_admin_actor or "unknown"
        try:
            if action == "train":
                await train_shadow_model(state, kind)
            elif action == "promote":
                promote_shadow_model(state)
            else:
                state.models.discard()
        except ModelActionError as ex:
            m.ADMIN_ACTIONS_TOTAL.labels(action=f"{action}_model", result="refused").inc()
            raise HTTPException(status_code=409, detail=str(ex)) from ex
        m.ADMIN_ACTIONS_TOTAL.labels(action=f"{action}_model", result="success").inc()
        report = model_report()
        state.logger.info(
            "admin_action",
            audit_type="admin",
            action=f"{action}_model",
            actor=actor,
            reason=reason,
            live_version=report["live_version"],
            live_kind=report["live_kind"],
            shadow_version=report["shadow_version"],
            shadow_kind=report["shadow_kind"],
        )
        return {"status": "ok", "actor": actor, "reason": reason, **report}

    @app.post("/feedback")
    async def feedback(
        body: FeedbackRequest,
        x_api_key: str | None = Header(default=None),
        x_admin_actor: str | None = Header(default=None),
    ) -> dict:
        """Say which events were fraud and which were not. A later answer replaces an earlier one.

        Needs the admin key: whoever can send this decides what the next model learns.
        """
        _require_admin_key(state, x_api_key)
        actor = x_admin_actor or "unknown"
        labels = {label.event_id: label.is_fraud for label in body.labels}
        state.feedback.flush()
        found, unknown = await asyncio.to_thread(state.feedback.label, labels, actor)
        for label in found:
            if label["is_new"]:
                m.FEEDBACK_TOTAL.labels(
                    is_fraud=str(label["is_fraud"]).lower(),
                    was_flagged=str(label["was_flagged"]).lower(),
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
        if not found:
            raise HTTPException(status_code=404, detail="unknown_event_ids")
        return {"status": "ok", "actor": actor, "saved": len(found), "unknown_event_ids": unknown}

    @app.get("/feedback/quality")
    async def feedback_quality(
        x_api_key: str | None = Header(default=None),
        days: float = Query(default=30.0, gt=0, le=3650),
    ) -> dict:
        """How good the alerts were, according to the feedback so far."""
        _require_admin_key(state, x_api_key)
        state.feedback.flush()
        return await asyncio.to_thread(state.feedback.quality, days)

    @app.get("/alerts", dependencies=[Depends(client_key)])
    async def alerts(limit: int = Query(default=200, ge=1)) -> list[dict]:
        cfg_lim = int(state.config["api"].get("max_alerts_returned", 200))
        limit = min(int(limit), cfg_lim)
        return [a.model_dump() for a in state.alerts.list(limit=limit)]

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    # Serve frontend dashboard
    frontend_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), "frontend")
    if os.path.isdir(frontend_dir):
        @app.get("/")
        async def dashboard() -> FileResponse:
            # Everything the dashboard needs comes from this service, so nothing else may load.
            headers = {
                "content-security-policy": "default-src 'self'; frame-ancestors 'none'",
                "x-content-type-options": "nosniff",
            }
            return FileResponse(os.path.join(frontend_dir, "index.html"), headers=headers)

        # The same paths as on a plain web server, so that the folder also works without this service.
        for folder in ("css", "js", "fonts"):
            app.mount(f"/{folder}", StaticFiles(directory=os.path.join(frontend_dir, folder)), name=folder)

    return app


def run_api(config_path: str | None = None) -> None:
    app = create_app(config_path=config_path)
    state: ServiceState = app.state.service  # type: ignore[attr-defined]
    host = str(state.config["api"]["host"])
    port = int(state.config["api"]["port"])

    # State lives in memory, so this must stay one process. log_config=None keeps logs as JSON.
    uvicorn.run(app, host=host, port=port, log_config=None, access_log=False)
