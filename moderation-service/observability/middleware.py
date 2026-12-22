import logging
from time import perf_counter

from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from observability import metrics
from observability.tracing import trace

logger = logging.getLogger(__name__)
EXCLUDED = {"/metrics", "/health/live", "/health/ready"}


class RequestMetrics:
    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)

        method = scope["method"]
        if method not in {"GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS", "TRACE", "CONNECT"}:
            method = "OTHER"
        track = scope["path"] not in EXCLUDED
        started = perf_counter()
        status = 500
        finished = False

        def finish():
            nonlocal finished
            if finished or not track:
                return
            finished = True
            path = getattr(scope.get("route"), "path", "unmatched")
            metrics.http_in_flight.dec()
            metrics.http_requests.labels(method, path, str(status)).inc()
            metrics.http_duration.labels(method, path).observe(perf_counter() - started)
            logger.info("%s %s %d", method, path, status)

        async def send_response(message: Message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                MutableHeaders(scope=message)["X-Request-ID"] = request_id
            await send(message)
            # Background audit runs after the client receives the last byte.
            if message["type"] == "http.response.body" and not message.get("more_body"):
                finish()

        with trace(Headers(scope=scope).get("X-Request-ID")) as request_id:
            scope.setdefault("state", {})["trace_id"] = request_id
            if track:
                metrics.http_in_flight.inc()
            try:
                await self.app(scope, receive, send_response)
            finally:
                finish()
