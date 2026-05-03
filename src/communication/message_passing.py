import asyncio
import json
import time
import uuid
from enum import Enum
from typing import Any, Dict, List, Optional, Callable
from dataclasses import dataclass, field, asdict

import aiohttp
import structlog

from src.utils.config import config
from src.utils.metrics import MetricsCollector

logger = structlog.get_logger(__name__)


class MessageType(str, Enum):
    # Raft messages
    VOTE_REQUEST = "vote_request"
    VOTE_RESPONSE = "vote_response"
    APPEND_ENTRIES = "append_entries"
    APPEND_ENTRIES_RESPONSE = "append_entries_response"

    # Lock messages
    LOCK_REQUEST = "lock_request"
    LOCK_GRANT = "lock_grant"
    LOCK_DENY = "lock_deny"
    LOCK_RELEASE = "lock_release"
    DEADLOCK_PROBE = "deadlock_probe"

    # Queue messages
    QUEUE_ENQUEUE = "queue_enqueue"
    QUEUE_DEQUEUE = "queue_dequeue"
    QUEUE_ACK = "queue_ack"
    QUEUE_SYNC = "queue_sync"
    QUEUE_REBALANCE = "queue_rebalance"

    # Cache messages
    CACHE_INVALIDATE = "cache_invalidate"
    CACHE_UPDATE = "cache_update"
    CACHE_FETCH = "cache_fetch"
    CACHE_FETCH_RESPONSE = "cache_fetch_response"
    CACHE_UPGRADE = "cache_upgrade"
    CACHE_DOWNGRADE = "cache_downgrade"

    # System messages
    HEARTBEAT = "heartbeat"
    NODE_JOIN = "node_join"
    NODE_LEAVE = "node_leave"
    HEALTH_CHECK = "health_check"
    HEALTH_RESPONSE = "health_response"


@dataclass
class Message:
    type: str
    sender_id: str
    payload: Dict[str, Any]
    msg_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: float = field(default_factory=time.time)
    term: int = 0  # Raft term

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "Message":
        return cls(**data)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, raw: str) -> "Message":
        return cls.from_dict(json.loads(raw))


class NetworkNode:
    """
    Representasi remote node dalam cluster.
    """
    def __init__(self, node_id: str, host: str, port: int):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.is_alive = True
        self.last_seen: float = time.time()
        self.latency_ms: float = 0.0

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.port}"

    def mark_alive(self, latency_ms: float = 0.0):
        self.is_alive = True
        self.last_seen = time.time()
        self.latency_ms = latency_ms

    def mark_dead(self):
        self.is_alive = False

    def __repr__(self):
        status = "ALIVE" if self.is_alive else "DEAD"
        return f"NetworkNode({self.node_id}@{self.host}:{self.port}, {status})"


class MessageBus:
    """
    Async message bus untuk mengirim dan menerima pesan antar node.
    Mendukung fire-and-forget dan request-response pattern.
    """

    def __init__(self, node_id: str, metrics: MetricsCollector):
        self.node_id = node_id
        self.metrics = metrics
        self._peers: Dict[str, NetworkNode] = {}
        self._handlers: Dict[str, Callable] = {}
        self._session: Optional[aiohttp.ClientSession] = None
        self._timeout = aiohttp.ClientTimeout(total=2.0, connect=0.5)

    async def start(self):
        self._session = aiohttp.ClientSession(timeout=self._timeout)
        logger.info("MessageBus started", node_id=self.node_id)

    async def stop(self):
        if self._session:
            await self._session.close()
        logger.info("MessageBus stopped", node_id=self.node_id)

    def add_peer(self, node: NetworkNode):
        self._peers[node.node_id] = node
        logger.debug("Peer added", peer_id=node.node_id)

    def remove_peer(self, node_id: str):
        self._peers.pop(node_id, None)

    def register_handler(self, msg_type: str, handler: Callable):
        """Register handler untuk message type tertentu."""
        self._handlers[msg_type] = handler

    async def send(
        self,
        target_id: str,
        message: Message,
        expect_response: bool = False
    ) -> Optional[dict]:
        """
        Kirim pesan ke node tertentu.
        Returns response jika expect_response=True.
        """
        peer = self._peers.get(target_id)
        if not peer:
            logger.warning("Peer not found", target=target_id)
            return None

        # IMPORTANT: Don't skip dead peers - always try to send!
        # Peers get marked dead on first failure, but should retry on election broadcasts

        url = f"{peer.base_url}/api/message"
        start = time.time()

        try:
            async with self._session.post(
                url,
                json=message.to_dict(),
                headers={"Content-Type": "application/json"}
            ) as resp:
                latency = (time.time() - start) * 1000
                peer.mark_alive(latency)
                self.metrics.record_message_sent(target_id, message.type)
                self.metrics.record_node_latency(target_id, time.time() - start)

                if resp.status == 200:
                    data = await resp.json()
                    return data
                else:
                    logger.warning(
                        "Non-200 response",
                        target=target_id,
                        status=resp.status
                    )
                    return None

        except asyncio.TimeoutError:
            peer.mark_dead()
            logger.warning("Timeout sending to peer", target=target_id)
            return None
        except aiohttp.ClientConnectorError:
            peer.mark_dead()
            logger.warning("Connection refused to peer", target=target_id)
            return None
        except Exception as e:
            peer.mark_dead()
            logger.error("Send error", target=target_id, error=str(e))
            return None

    async def broadcast(
        self,
        message: Message,
        exclude: Optional[List[str]] = None
    ) -> Dict[str, Optional[dict]]:
        """Broadcast pesan ke semua peer kecuali yang di-exclude."""
        exclude = exclude or []
        tasks = {}
        for peer_id, peer in self._peers.items():
            if peer_id not in exclude:
                tasks[peer_id] = self.send(peer_id, message)

        results = {}
        if tasks:
            responses = await asyncio.gather(*tasks.values(), return_exceptions=True)
            for peer_id, response in zip(tasks.keys(), responses):
                if isinstance(response, Exception):
                    results[peer_id] = None
                else:
                    results[peer_id] = response

        return results

    async def handle_incoming(self, data: dict) -> dict:
        """Handle incoming message dari HTTP endpoint."""
        try:
            msg = Message.from_dict(data)
            self.metrics.record_message_received(msg.sender_id, msg.type)

            handler = self._handlers.get(msg.type)
            if handler:
                result = await handler(msg)
                return result or {"status": "ok"}
            else:
                logger.debug("No handler for message type", msg_type=msg.type)
                return {"status": "no_handler"}
        except Exception as e:
            logger.error("Error handling message", error=str(e))
            return {"status": "error", "detail": str(e)}

    def get_alive_peers(self) -> List[NetworkNode]:
        return [p for p in self._peers.values() if p.is_alive]

    def get_peer_count(self) -> int:
        return len(self._peers)