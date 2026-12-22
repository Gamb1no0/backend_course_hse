import json
import logging
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from uuid import uuid4

trace_id = ContextVar("trace_id", default="-")


@contextmanager
def trace(value: str | None):
    # Only propagate short printable ASCII values to HTTP and Kafka headers.
    if not value or len(value) > 128 or not value.isascii() or not value.isprintable() or " " in value:
        value = uuid4().hex
    token = trace_id.set(value)
    try:
        yield value
    finally:
        trace_id.reset(token)


class JsonFormatter(logging.Formatter):
    def format(self, record):
        entry = {
            "time": datetime.now(timezone.utc).isoformat(),
            "trace_id": trace_id.get(),
            "logger": record.name,
            "level": record.levelname,
            "message": record.getMessage(),
        }
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, ensure_ascii=False)


def configure_logging():
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        logger = logging.getLogger(name)
        if name == "uvicorn.access" and not logger.handlers and not logger.propagate:
            continue
        logger.handlers.clear()
        logger.propagate = True
