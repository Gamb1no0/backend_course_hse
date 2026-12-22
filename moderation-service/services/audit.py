import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from observability.tracing import trace_id

LOG_DIR = Path(__file__).resolve().parents[1] / "logs"
AUDIT_LOG = LOG_DIR / "predictions.jsonl"
logger = logging.getLogger(__name__)


def log_prediction(item_id: int, result: bool, endpoint: str) -> None:
    entry = {
        "trace_id": trace_id.get(),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "item_id": item_id,
        "result": result,
        "endpoint": endpoint,
    }
    try:
        AUDIT_LOG.parent.mkdir(parents=True, exist_ok=True)
        with AUDIT_LOG.open("a", encoding="utf-8") as log:
            log.write(json.dumps(entry) + "\n")
    except OSError:
        logger.exception("Could not write prediction audit log")
