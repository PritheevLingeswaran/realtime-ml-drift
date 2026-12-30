from __future__ import annotations

import time
from collections import OrderedDict

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from src.monitoring import metrics as m

# Health checks and metrics must keep working while a client is being throttled.
UNLIMITED_PATHS = frozenset({"/health", "/health/live", "/health/ready", "/metrics"})


class RateLimiter:
    """Token bucket per client, with a cap on how many clients are remembered."""

    def __init__(self, per_minute: int, max_clients: int = 10_000) -> None:
        self.capacity = float(max(1, per_minute))
        self.refill_per_s = self.capacity / 60.0
        self.max_clients = max_clients
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()

    def allow(self, client: str, now: float) -> bool:
        tokens, updated = self._buckets.pop(client, (self.capacity, now))
        tokens = min(self.capacity, tokens + max(0.0, now - updated) * self.refill_per_s)
        allowed = tokens >= 1.0
        self._buckets[client] = (tokens - 1.0 if allowed else tokens, now)
        if len(self._buckets) > self.max_clients:
            self._buckets.popitem(last=False)
        return allowed


class RequestLimitsMiddleware:
    """Limits request rate and body size.

    The body is counted as it arrives. Trusting Content-Length alone would let a chunked
    request of any size through.
    """

    def __init__(self, app: ASGIApp, *, limiter: RateLimiter, max_body_bytes: int) -> None:
        self.app = app
        self.limiter = limiter
        self.max_body_bytes = max_body_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in UNLIMITED_PATHS:
            await self.app(scope, receive, send)
            return

        client = scope["client"][0] if scope.get("client") else "unknown"
        if not self.limiter.allow(client, time.monotonic()):
            m.ERRORS_TOTAL.labels(component="api").inc()
            response = JSONResponse(
                {"detail": "rate_limited"}, status_code=429, headers={"Retry-After": "1"}
            )
            await response(scope, receive, send)
            return

        body = bytearray()
        more = True
        while more:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            body += message.get("body", b"")
            more = message.get("more_body", False)
            if len(body) > self.max_body_bytes:
                response = JSONResponse({"detail": "request_too_large"}, status_code=413)
                await response(scope, receive, send)
                return

        delivered = False

        async def replay() -> Message:
            nonlocal delivered
            if delivered:
                return await receive()
            delivered = True
            return {"type": "http.request", "body": bytes(body), "more_body": False}

        await self.app(scope, replay, send)
