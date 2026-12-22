"""Prometheus collectors shared by the API, worker and outbox relay."""

from prometheus_client import Counter, Gauge, Histogram

# The first buckets separate local Redis hits from SQL. Finer steps around
# 300 ms, the SLO boundary and the 3 s timeout keep quantiles useful on misses.
# 6 s covers the longest simulated call, with headroom for scheduling and I/O.
DURATIONS = (
    0.001,
    0.0025,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.15,
    0.2,
    0.25,
    0.3,
    0.35,
    0.4,
    0.5,
    0.75,
    1,
    1.5,
    2,
    2.5,
    3,
    3.5,
    4,
    5,
    6,
    8,
    10,
)

http_requests = Counter("http_requests_total", "HTTP responses", ["method", "path", "status"])
http_duration = Histogram(
    "http_request_duration_seconds", "HTTP latency", ["method", "path"], buckets=DURATIONS
)
http_in_flight = Gauge("http_in_flight_requests", "Active HTTP requests")
db_in_use = Gauge("db_connections_in_use", "Connections checked out from the pool")
db_timeouts = Counter("db_acquire_timeouts_total", "Pool acquisition timeouts")

predictions = Counter("model_predictions_total", "Model outcomes", ["result"])
model_duration = Histogram("model_prediction_duration_seconds", "Model latency", buckets=DURATIONS)
model_in_flight = Gauge("model_in_flight", "Running model calls")
rejected = Counter("model_rejected_total", "Requests shed before inference")
cache = Counter("cache_requests_total", "Cache lookups and operation errors", ["result"])

messages = Counter("moderation_messages_total", "Final message outcomes", ["status"])
retries = Counter("moderation_retries_total", "Retries after a temporary failure")
dlq = Counter("moderation_dlq_total", "Acknowledged DLQ publications")
e2e = Histogram(
    "moderation_task_e2e_seconds",
    "Time from task creation to persistence",
    buckets=(*DURATIONS, 15, 30, 60, 120, 300, 600, 1800, 3600),
)
unpublished = Gauge("outbox_unpublished", "Unpublished outbox rows")
oldest_age = Gauge("outbox_oldest_unpublished_age_seconds", "Age of oldest unpublished row")

for result in ("ok", "violation", "error", "timeout"):
    predictions.labels(result)
for result in ("hit", "miss", "error"):
    cache.labels(result)
for status in ("completed", "duplicate", "failed"):
    messages.labels(status)
