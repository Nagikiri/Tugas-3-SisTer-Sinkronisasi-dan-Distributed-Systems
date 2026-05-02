import asyncio
import hashlib
import json
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field, asdict
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

import structlog
import redis.asyncio as aioredis

from src.nodes.base_node import BaseNode
from src.communication.message_passing import Message, MessageType
from src.utils.config import AppConfig, config
from src.utils.metrics import MetricsCollector

logger = structlog.get_logger(__name__)


@dataclass
class QueueMessage:
    """Pesan dalam distributed queue."""
    message_id: str
    queue_name: str
    payload: Any
    producer_id: str
    timestamp: float = field(default_factory=time.time)
    attempt_count: int = 0
    max_attempts: int = 3
    partition_key: Optional[str] = None
    delivery_timestamp: Optional[float] = None
    ack_id: Optional[str] = None

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "QueueMessage":
        return cls(**d)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, raw: str) -> "QueueMessage":
        return cls.from_dict(json.loads(raw))

    @property
    def is_exhausted(self) -> bool:
        return self.attempt_count >= self.max_attempts


class ConsistentHashRing:

    def __init__(self, virtual_nodes: int = 150):
        self.virtual_nodes = virtual_nodes
        self._ring: Dict[int, str] = {}  # hash → node_id
        self._sorted_keys: List[int] = []
        self._nodes: Set[str] = set()

    def add_node(self, node_id: str):
        """Tambah node ke ring."""
        self._nodes.add(node_id)
        for i in range(self.virtual_nodes):
            key = f"{node_id}:{i}"
            h = self._hash(key)
            self._ring[h] = node_id

        self._sorted_keys = sorted(self._ring.keys())
        logger.debug("Node added to ring", node_id=node_id, total_nodes=len(self._nodes))

    def remove_node(self, node_id: str):
        """Hapus node dari ring."""
        self._nodes.discard(node_id)
        for i in range(self.virtual_nodes):
            key = f"{node_id}:{i}"
            h = self._hash(key)
            self._ring.pop(h, None)

        self._sorted_keys = sorted(self._ring.keys())
        logger.debug("Node removed from ring", node_id=node_id)

    def get_node(self, key: str) -> Optional[str]:
        """Return node yang bertanggung jawab untuk key ini."""
        if not self._ring:
            return None

        h = self._hash(key)

        # Binary search untuk node terdekat di clockwise direction
        lo, hi = 0, len(self._sorted_keys) - 1
        while lo < hi:
            mid = (lo + hi) // 2
            if self._sorted_keys[mid] < h:
                lo = mid + 1
            else:
                hi = mid

        idx = lo % len(self._sorted_keys)
        return self._ring[self._sorted_keys[idx]]

    def get_nodes_for_key(self, key: str, count: int = 2) -> List[str]:
        if not self._ring or count == 0:
            return []

        h = self._hash(key)
        result = []
        seen = set()

        # Start dari posisi hash, jalan clockwise
        start_idx = 0
        for i, k in enumerate(self._sorted_keys):
            if k >= h:
                start_idx = i
                break

        for i in range(len(self._sorted_keys)):
            idx = (start_idx + i) % len(self._sorted_keys)
            node = self._ring[self._sorted_keys[idx]]
            if node not in seen:
                seen.add(node)
                result.append(node)
            if len(result) >= count:
                break

        return result

    def _hash(self, key: str) -> int:
        return int(hashlib.md5(key.encode()).hexdigest(), 16)

    @property
    def nodes(self) -> Set[str]:
        return set(self._nodes)


class DistributedQueue(BaseNode):

    def __init__(self, app_config: Optional[AppConfig] = None):
        super().__init__(app_config)
        self.cfg = app_config or config

        self.queue_name = self.cfg.queue.name
        self._hash_ring = ConsistentHashRing()

        # In-memory queue (backup jika Redis tidak tersedia)
        self._local_queues: Dict[str, asyncio.Queue] = defaultdict(
            lambda: asyncio.Queue(maxsize=self.cfg.queue.max_size)
        )

        # Unacknowledged messages (untuk at-least-once)
        self._unacked: Dict[str, QueueMessage] = {}
        self._unacked_timeout = 30.0  # Redeliver setelah 30s

        # Consumer registry
        self._consumers: Dict[str, Callable] = {}

        # Redis client
        self._redis: Optional[aioredis.Redis] = None

        # Partition ownership
        self._owned_partitions: Set[str] = set()

        # Register handlers
        self.bus.register_handler(MessageType.QUEUE_ENQUEUE, self._handle_enqueue)
        self.bus.register_handler(MessageType.QUEUE_DEQUEUE, self._handle_dequeue)
        self.bus.register_handler(MessageType.QUEUE_ACK, self._handle_ack)
        self.bus.register_handler(MessageType.QUEUE_SYNC, self._handle_sync)
        self.bus.register_handler(MessageType.QUEUE_REBALANCE, self._handle_rebalance)

        self.failure_detector.on_node_failure(self._on_node_failure)
        self.failure_detector.on_node_recovery(self._on_node_recovery)

    async def on_start(self):
        # Setup Redis
        try:
            self._redis = aioredis.from_url(
                self.cfg.redis.url,
                encoding="utf-8",
                decode_responses=True
            )
            await self._redis.ping()
            logger.info("Redis connected", url=self.cfg.redis.url)
        except Exception as e:
            logger.warning("Redis unavailable, using in-memory only", error=str(e))
            self._redis = None

        # Setup hash ring
        self._hash_ring.add_node(self.node_id)
        for node in self.cfg.cluster.nodes:
            if node["id"] != self.node_id:
                self._hash_ring.add_node(node["id"])

        # Claim partition ownership
        self._owned_partitions = {self.node_id}

        asyncio.create_task(self._redelivery_loop())
        asyncio.create_task(self._metrics_update_loop())
        logger.info("DistributedQueue started", node_id=self.node_id)

    async def on_stop(self):
        if self._redis:
            await self._redis.aclose()

    # ── Producer API ──────────────────────────────────────────────────────────

    async def produce(
        self,
        payload: Any,
        partition_key: Optional[str] = None,
        queue_name: Optional[str] = None
    ) -> str:
        """
        Publish message ke queue.
        Returns message_id.
        """
        qname = queue_name or self.queue_name
        msg = QueueMessage(
            message_id=str(uuid.uuid4()),
            queue_name=qname,
            payload=payload,
            producer_id=self.node_id,
            partition_key=partition_key or str(uuid.uuid4())
        )

        # Tentukan node yang bertanggung jawab
        target_node = self._hash_ring.get_node(msg.partition_key)

        if target_node == self.node_id:
            await self._enqueue_local(msg)
        else:
            await self._forward_enqueue(target_node, msg)

        self.metrics.record_message_produced(qname)
        logger.debug(
            "Message produced",
            msg_id=msg.message_id,
            target=target_node
        )
        return msg.message_id

    async def _enqueue_local(self, msg: QueueMessage):
        """Enqueue message ke local storage."""
        # Persist ke Redis
        if self._redis:
            await self._persist_message(msg)

        # Enqueue ke in-memory queue
        try:
            await asyncio.wait_for(
                self._local_queues[msg.queue_name].put(msg),
                timeout=1.0
            )
        except asyncio.TimeoutError:
            logger.warning("Queue full, dropping message", msg_id=msg.message_id)

    async def _forward_enqueue(self, target_node: str, msg: QueueMessage):
        """Forward message ke node lain."""
        forward_msg = Message(
            type=MessageType.QUEUE_ENQUEUE,
            sender_id=self.node_id,
            payload={"message": msg.to_dict()}
        )
        response = await self.bus.send(target_node, forward_msg)
        if not response:
            # Fallback: enqueue locally
            logger.warning("Forward failed, enqueueing locally", target=target_node)
            await self._enqueue_local(msg)

    # ── Consumer API ──────────────────────────────────────────────────────────

    async def consume(
        self,
        consumer_id: str,
        queue_name: Optional[str] = None,
        timeout: float = 5.0
    ) -> Optional[Tuple[QueueMessage, str]]:
        """
        Consume satu message dari queue.
        Returns: (message, ack_id) atau None jika timeout
        """
        qname = queue_name or self.queue_name

        try:
            msg: QueueMessage = await asyncio.wait_for(
                self._local_queues[qname].get(),
                timeout=timeout
            )
        except asyncio.TimeoutError:
            return None

        msg.attempt_count += 1
        msg.delivery_timestamp = time.time()
        ack_id = str(uuid.uuid4())
        msg.ack_id = ack_id

        # Track untuk at-least-once guarantee
        self._unacked[ack_id] = msg

        self.metrics.record_message_consumed(qname)
        self.metrics.record_queue_latency(
            msg.delivery_timestamp - msg.timestamp
        )

        logger.debug(
            "Message consumed",
            msg_id=msg.message_id,
            consumer=consumer_id,
            attempt=msg.attempt_count
        )

        return msg, ack_id

    async def acknowledge(self, ack_id: str) -> bool:
        msg = self._unacked.pop(ack_id, None)
        if not msg:
            return False

        # Hapus dari Redis
        if self._redis:
            await self._delete_persisted_message(msg)

        logger.debug("Message acknowledged", ack_id=ack_id)
        return True

    async def consume_loop(
        self,
        consumer_id: str,
        handler: Callable,
        queue_name: Optional[str] = None
    ):
        qname = queue_name or self.queue_name
        logger.info(
            "Consumer loop started",
            consumer_id=consumer_id,
            queue=qname
        )

        while self._running:
            result = await self.consume(consumer_id, qname)
            if result:
                msg, ack_id = result
                try:
                    await handler(msg)
                    await self.acknowledge(ack_id)
                except Exception as e:
                    logger.error(
                        "Consumer handler error",
                        error=str(e),
                        msg_id=msg.message_id
                    )
                    # Message akan dikirim ulang oleh redelivery loop

    # ── Redis Persistence ─────────────────────────────────────────────────────

    async def _persist_message(self, msg: QueueMessage):
        """Persist message ke Redis."""
        if not self._redis:
            return
        try:
            key = f"queue:{msg.queue_name}:{msg.message_id}"
            await self._redis.set(
                key,
                msg.to_json(),
                ex=86400  # Expire setelah 1 hari
            )
            # Add ke sorted set untuk ordering
            await self._redis.zadd(
                f"queue_order:{msg.queue_name}",
                {msg.message_id: msg.timestamp}
            )
        except Exception as e:
            logger.error("Redis persist error", error=str(e))

    async def _delete_persisted_message(self, msg: QueueMessage):
        """Hapus message dari Redis setelah ack."""
        if not self._redis:
            return
        try:
            await self._redis.delete(f"queue:{msg.queue_name}:{msg.message_id}")
            await self._redis.zrem(f"queue_order:{msg.queue_name}", msg.message_id)
        except Exception as e:
            logger.error("Redis delete error", error=str(e))

    async def _recover_from_redis(self, queue_name: str):
        """Recover unprocessed messages dari Redis setelah restart."""
        if not self._redis:
            return
        try:
            msg_ids = await self._redis.zrange(f"queue_order:{queue_name}", 0, -1)
            recovered = 0
            for msg_id in msg_ids:
                raw = await self._redis.get(f"queue:{queue_name}:{msg_id}")
                if raw:
                    msg = QueueMessage.from_json(raw)
                    if not self._local_queues[queue_name].full():
                        await self._local_queues[queue_name].put(msg)
                        recovered += 1
            logger.info(
                "Recovered messages from Redis",
                queue=queue_name,
                count=recovered
            )
        except Exception as e:
            logger.error("Recovery error", error=str(e))

    # ── Redelivery Loop ───────────────────────────────────────────────────────

    async def _redelivery_loop(self):
        """Redeliver unacknowledged messages setelah timeout."""
        while self._running:
            now = time.time()
            to_redeliver = [
                msg for msg in self._unacked.values()
                if msg.delivery_timestamp and
                   (now - msg.delivery_timestamp) > self._unacked_timeout
            ]

            for msg in to_redeliver:
                if msg.is_exhausted:
                    logger.warning(
                        "Message exhausted, moving to DLQ",
                        msg_id=msg.message_id
                    )
                    self._unacked.pop(msg.ack_id, None)
                    # Dead letter queue
                    await self._send_to_dlq(msg)
                else:
                    logger.info(
                        "Redelivering message",
                        msg_id=msg.message_id,
                        attempt=msg.attempt_count
                    )
                    self._unacked.pop(msg.ack_id, None)
                    await self._local_queues[msg.queue_name].put(msg)

            await asyncio.sleep(5.0)

    async def _send_to_dlq(self, msg: QueueMessage):
        """Send exhausted message ke Dead Letter Queue."""
        if self._redis:
            try:
                await self._redis.lpush(
                    f"dlq:{msg.queue_name}",
                    msg.to_json()
                )
            except Exception as e:
                logger.error("DLQ error", error=str(e))

    # ── Failure Handling ──────────────────────────────────────────────────────

    async def _on_node_failure(self, failed_node_id: str):
        """Handle node failure: ambil alih partisi."""
        logger.warning("Node failed, rebalancing", failed_node=failed_node_id)
        self._hash_ring.remove_node(failed_node_id)
        await self._rebalance_partitions()

    async def _on_node_recovery(self, recovered_node_id: str):
        """Handle node recovery: kembalikan partisi."""
        logger.info("Node recovered, rebalancing", recovered_node=recovered_node_id)
        self._hash_ring.add_node(recovered_node_id)
        await self._rebalance_partitions()

    async def _rebalance_partitions(self):
        """Trigger rebalancing ke semua nodes."""
        msg = Message(
            type=MessageType.QUEUE_REBALANCE,
            sender_id=self.node_id,
            payload={"trigger": self.node_id, "timestamp": time.time()}
        )
        await self.bus.broadcast(msg)

    # ── Metrics ───────────────────────────────────────────────────────────────

    async def _metrics_update_loop(self):
        while self._running:
            for qname, q in self._local_queues.items():
                self.metrics.set_queue_size(qname, q.qsize())
            await asyncio.sleep(5.0)

    # ── Message Handlers ──────────────────────────────────────────────────────

    async def _handle_enqueue(self, msg: Message) -> dict:
        """Handle remote enqueue request."""
        msg_data = msg.payload.get("message")
        if msg_data:
            queue_msg = QueueMessage.from_dict(msg_data)
            await self._enqueue_local(queue_msg)
            return {"status": "ok", "message_id": queue_msg.message_id}
        return {"status": "error"}

    async def _handle_dequeue(self, msg: Message) -> dict:
        """Handle remote dequeue request."""
        consumer_id = msg.payload.get("consumer_id", msg.sender_id)
        result = await self.consume(consumer_id)
        if result:
            queue_msg, ack_id = result
            return {
                "status": "ok",
                "message": queue_msg.to_dict(),
                "ack_id": ack_id
            }
        return {"status": "empty"}

    async def _handle_ack(self, msg: Message) -> dict:
        """Handle remote ack."""
        ack_id = msg.payload.get("ack_id")
        success = await self.acknowledge(ack_id)
        return {"status": "ok" if success else "error"}

    async def _handle_sync(self, msg: Message) -> dict:
        """Handle sync request untuk state sharing."""
        return {
            "queue_sizes": {
                name: q.qsize()
                for name, q in self._local_queues.items()
            },
            "unacked_count": len(self._unacked)
        }

    async def _handle_rebalance(self, msg: Message) -> dict:
        """Handle rebalance request."""
        logger.info("Rebalance requested", trigger=msg.payload.get("trigger"))
        return {"status": "ok"}

    async def get_state(self) -> dict:
        base = await super().get_state()
        return {
            **base,
            "queue": {
                "queues": {
                    name: q.qsize()
                    for name, q in self._local_queues.items()
                },
                "unacked_count": len(self._unacked),
                "hash_ring_nodes": list(self._hash_ring.nodes)
            }
        }