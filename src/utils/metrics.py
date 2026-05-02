import time
import asyncio
from typing import Dict, Optional
from collections import defaultdict, deque
from prometheus_client import (
    Counter, Gauge, Histogram, Summary,
    start_http_server, REGISTRY
)
import structlog

logger = structlog.get_logger(__name__)


# ─── Prometheus Metrics ────────────────────────────────────────────────────────

# Lock Manager Metrics
LOCK_REQUESTS_TOTAL = Counter(
    "distributed_lock_requests_total",
    "Total lock requests",
    ["node_id", "lock_type", "status"]
)

LOCK_ACQUIRE_DURATION = Histogram(
    "distributed_lock_acquire_duration_seconds",
    "Time to acquire distributed lock",
    ["node_id", "lock_type"],
    buckets=[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0]
)

ACTIVE_LOCKS = Gauge(
    "distributed_active_locks",
    "Number of currently held locks",
    ["node_id"]
)

# Queue Metrics
QUEUE_MESSAGES_PRODUCED = Counter(
    "distributed_queue_messages_produced_total",
    "Total messages produced",
    ["node_id", "queue_name"]
)

QUEUE_MESSAGES_CONSUMED = Counter(
    "distributed_queue_messages_consumed_total",
    "Total messages consumed",
    ["node_id", "queue_name"]
)

QUEUE_SIZE = Gauge(
    "distributed_queue_size",
    "Current queue size",
    ["node_id", "queue_name"]
)

QUEUE_LATENCY = Histogram(
    "distributed_queue_message_latency_seconds",
    "Message end-to-end latency",
    ["node_id"],
    buckets=[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0]
)

# Cache Metrics
CACHE_HITS = Counter(
    "distributed_cache_hits_total",
    "Cache hit count",
    ["node_id", "protocol"]
)

CACHE_MISSES = Counter(
    "distributed_cache_misses_total",
    "Cache miss count",
    ["node_id", "protocol"]
)

CACHE_INVALIDATIONS = Counter(
    "distributed_cache_invalidations_total",
    "Cache invalidation events",
    ["node_id"]
)

CACHE_SIZE_GAUGE = Gauge(
    "distributed_cache_entries",
    "Number of cache entries",
    ["node_id"]
)

# Raft Metrics
RAFT_LEADER_ELECTIONS = Counter(
    "raft_leader_elections_total",
    "Total leader elections",
    ["node_id"]
)

RAFT_CURRENT_TERM = Gauge(
    "raft_current_term",
    "Current Raft term",
    ["node_id"]
)

RAFT_IS_LEADER = Gauge(
    "raft_is_leader",
    "Whether this node is the leader (1=yes, 0=no)",
    ["node_id"]
)

# Network Metrics
MESSAGES_SENT = Counter(
    "distributed_messages_sent_total",
    "Messages sent",
    ["node_id", "target", "message_type"]
)

MESSAGES_RECEIVED = Counter(
    "distributed_messages_received_total",
    "Messages received",
    ["node_id", "source", "message_type"]
)

NODE_LATENCY = Histogram(
    "distributed_node_latency_seconds",
    "Inter-node communication latency",
    ["source", "target"],
    buckets=[0.001, 0.005, 0.01, 0.05, 0.1, 0.5]
)


class MetricsCollector:
    """
    Central metrics collector dengan in-memory time series.
    Mendukung Prometheus export dan local aggregation.
    """

    def __init__(self, node_id: str, enabled: bool = True):
        self.node_id = node_id
        self.enabled = enabled
        self._start_time = time.time()

        # In-memory time series (rolling window 1000 points)
        self._latency_samples: deque = deque(maxlen=1000)
        self._throughput_samples: deque = deque(maxlen=1000)
        self._error_counts: Dict[str, int] = defaultdict(int)
        self._operation_counts: Dict[str, int] = defaultdict(int)

    def start_server(self, port: int = 9090):
        """Start Prometheus HTTP server."""
        if self.enabled:
            try:
                start_http_server(port)
                logger.info("Metrics server started", port=port)
            except OSError:
                logger.warning("Metrics port already in use", port=port)

    def record_lock_request(self, lock_type: str, status: str):
        if self.enabled:
            LOCK_REQUESTS_TOTAL.labels(
                node_id=self.node_id,
                lock_type=lock_type,
                status=status
            ).inc()
        self._operation_counts[f"lock_{status}"] += 1

    def record_lock_duration(self, lock_type: str, duration: float):
        if self.enabled:
            LOCK_ACQUIRE_DURATION.labels(
                node_id=self.node_id,
                lock_type=lock_type
            ).observe(duration)
        self._latency_samples.append(("lock", time.time(), duration))

    def set_active_locks(self, count: int):
        if self.enabled:
            ACTIVE_LOCKS.labels(node_id=self.node_id).set(count)

    def record_message_produced(self, queue_name: str):
        if self.enabled:
            QUEUE_MESSAGES_PRODUCED.labels(
                node_id=self.node_id,
                queue_name=queue_name
            ).inc()
        self._operation_counts["produced"] += 1

    def record_message_consumed(self, queue_name: str):
        if self.enabled:
            QUEUE_MESSAGES_CONSUMED.labels(
                node_id=self.node_id,
                queue_name=queue_name
            ).inc()
        self._operation_counts["consumed"] += 1

    def set_queue_size(self, queue_name: str, size: int):
        if self.enabled:
            QUEUE_SIZE.labels(
                node_id=self.node_id,
                queue_name=queue_name
            ).set(size)

    def record_queue_latency(self, latency: float):
        if self.enabled:
            QUEUE_LATENCY.labels(node_id=self.node_id).observe(latency)
        self._latency_samples.append(("queue", time.time(), latency))

    def record_cache_hit(self, protocol: str):
        if self.enabled:
            CACHE_HITS.labels(
                node_id=self.node_id,
                protocol=protocol
            ).inc()
        self._operation_counts["cache_hit"] += 1

    def record_cache_miss(self, protocol: str):
        if self.enabled:
            CACHE_MISSES.labels(
                node_id=self.node_id,
                protocol=protocol
            ).inc()
        self._operation_counts["cache_miss"] += 1

    def record_cache_invalidation(self):
        if self.enabled:
            CACHE_INVALIDATIONS.labels(node_id=self.node_id).inc()
        self._operation_counts["cache_invalidation"] += 1

    def set_cache_size(self, size: int):
        if self.enabled:
            CACHE_SIZE_GAUGE.labels(node_id=self.node_id).set(size)

    def record_raft_election(self):
        if self.enabled:
            RAFT_LEADER_ELECTIONS.labels(node_id=self.node_id).inc()

    def set_raft_term(self, term: int):
        if self.enabled:
            RAFT_CURRENT_TERM.labels(node_id=self.node_id).set(term)

    def set_raft_leader(self, is_leader: bool):
        if self.enabled:
            RAFT_IS_LEADER.labels(node_id=self.node_id).set(1 if is_leader else 0)

    def record_message_sent(self, target: str, msg_type: str):
        if self.enabled:
            MESSAGES_SENT.labels(
                node_id=self.node_id,
                target=target,
                message_type=msg_type
            ).inc()

    def record_message_received(self, source: str, msg_type: str):
        if self.enabled:
            MESSAGES_RECEIVED.labels(
                node_id=self.node_id,
                source=source,
                message_type=msg_type
            ).inc()

    def record_node_latency(self, target: str, latency: float):
        if self.enabled:
            NODE_LATENCY.labels(
                source=self.node_id,
                target=target
            ).observe(latency)

    def get_summary(self) -> dict:
        """Return metrics summary."""
        uptime = time.time() - self._start_time
        latencies = [s[2] for s in self._latency_samples]
        return {
            "node_id": self.node_id,
            "uptime_seconds": round(uptime, 2),
            "operations": dict(self._operation_counts),
            "latency": {
                "avg": round(sum(latencies) / len(latencies), 4) if latencies else 0,
                "min": round(min(latencies), 4) if latencies else 0,
                "max": round(max(latencies), 4) if latencies else 0,
                "p95": round(sorted(latencies)[int(len(latencies) * 0.95)], 4) if len(latencies) > 20 else 0,
            },
            "cache_hit_rate": (
                self._operation_counts["cache_hit"] /
                max(1, self._operation_counts["cache_hit"] + self._operation_counts["cache_miss"])
            )
        }