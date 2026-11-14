"""Prometheus metrics, served at GET /metrics.

Labels are bounded on purpose (HTTP code, event status): never source_id, seq or anything
unbounded. Every label combination is a separate time series held in memory forever.
"""

from prometheus_client import Counter, Gauge, Histogram

LATENCY_BUCKETS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)

BATCHES = Counter("eventflow_ingest_batches", "Batch requests, by HTTP status code", ["code"])
EVENTS = Counter("eventflow_ingest_events", "Events in committed batches, by result status", ["status"])
INFLIGHT = Gauge("eventflow_ingest_inflight_batches", "Batches being processed right now")
BATCH_SECONDS = Histogram(
    "eventflow_ingest_batch_seconds", "Wall time per batch request, all outcomes", buckets=LATENCY_BUCKETS
)
STORE_SECONDS = Histogram(
    "eventflow_ingest_store_seconds", "Wall time of the storage transaction", buckets=LATENCY_BUCKETS
)
BATCH_EVENTS = Histogram(
    "eventflow_ingest_batch_events", "Events per committed batch", buckets=(1, 10, 50, 100, 250, 500)
)

# Create every series at 0 up front. A series that appears only after its first increment
# makes rate() and alerts blind to the first occurrence.
for _code in ("200", "400", "401", "413", "429", "503"):
    BATCHES.labels(code=_code)
for _status in ("stored", "duplicate", "rejected", "conflict"):
    EVENTS.labels(status=_status)
