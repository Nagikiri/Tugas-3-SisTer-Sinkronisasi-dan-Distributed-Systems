import asyncio
import math
import time
from collections import deque
from typing import Dict, Optional, Callable
import structlog

from src.communication.message_passing import MessageBus, Message, MessageType
from src.utils.metrics import MetricsCollector

logger = structlog.get_logger(__name__)


class HeartbeatWindow:

    def __init__(self, max_size: int = 100):
        self._intervals: deque = deque(maxlen=max_size)
        self._last_heartbeat: Optional[float] = None

    def record(self, timestamp: float):
        if self._last_heartbeat is not None:
            interval = timestamp - self._last_heartbeat
            self._intervals.append(interval)
        self._last_heartbeat = timestamp

    @property
    def mean(self) -> float:
        if not self._intervals:
            return 1.0
        return sum(self._intervals) / len(self._intervals)

    @property
    def variance(self) -> float:
        if len(self._intervals) < 2:
            return 0.1
        mu = self.mean
        return sum((x - mu) ** 2 for x in self._intervals) / len(self._intervals)

    @property
    def std(self) -> float:
        return math.sqrt(self.variance)


class PhiAccrualFailureDetector:
    
    def __init__(self, threshold: float = 8.0):
        self.threshold = threshold
        self._windows: Dict[str, HeartbeatWindow] = {}
        self._last_heartbeats: Dict[str, float] = {}

    def heartbeat(self, node_id: str):
        """Record heartbeat dari node."""
        now = time.time()
        if node_id not in self._windows:
            self._windows[node_id] = HeartbeatWindow()
        self._windows[node_id].record(now)
        self._last_heartbeats[node_id] = now

    def phi(self, node_id: str) -> float:
        
        if node_id not in self._last_heartbeats:
            return 0.0

        window = self._windows.get(node_id)
        if not window or not window._intervals:
            return 0.0

        elapsed = time.time() - self._last_heartbeats[node_id]
        mean = window.mean
        std = max(window.std, 0.01)  # Hindari division by zero

        # CDF of normal distribution
        try:
            z = (elapsed - mean) / std
            phi = -math.log10(1 - self._normal_cdf(z))
        except (ValueError, ZeroDivisionError):
            phi = 0.0

        return phi

    def is_alive(self, node_id: str) -> bool:
        """Return True jika node dianggap alive."""
        return self.phi(node_id) < self.threshold

    def _normal_cdf(self, x: float) -> float:
        """Approximate normal CDF."""
        return 0.5 * (1 + math.erf(x / math.sqrt(2)))


class FailureDetector:
   
    def __init__(
        self,
        node_id: str,
        message_bus: MessageBus,
        metrics: MetricsCollector,
        heartbeat_interval: float = 0.5,
        failure_timeout: float = 3.0
    ):
        self.node_id = node_id
        self.bus = message_bus
        self.metrics = metrics
        self.heartbeat_interval = heartbeat_interval
        self.failure_timeout = failure_timeout

        self._phi_detector = PhiAccrualFailureDetector(threshold=8.0)
        self._on_failure_callbacks: list = []
        self._on_recovery_callbacks: list = []
        self._node_states: Dict[str, bool] = {}  # node_id -> was_alive
        self._running = False

    def on_node_failure(self, callback: Callable):
        self._on_failure_callbacks.append(callback)

    def on_node_recovery(self, callback: Callable):
        self._on_recovery_callbacks.append(callback)

    async def start(self):
        self._running = True
        asyncio.create_task(self._heartbeat_loop())
        asyncio.create_task(self._check_loop())
        logger.info("FailureDetector started", node_id=self.node_id)

    async def stop(self):
        self._running = False

    def record_heartbeat(self, node_id: str):
        """Called when we receive heartbeat from a node."""
        self._phi_detector.heartbeat(node_id)

    async def _heartbeat_loop(self):
        """Send heartbeats to all peers."""
        while self._running:
            try:
                msg = Message(
                    type=MessageType.HEARTBEAT,
                    sender_id=self.node_id,
                    payload={"timestamp": time.time()}
                )
                await self.bus.broadcast(msg)
            except Exception as e:
                logger.error("Heartbeat error", error=str(e))
            await asyncio.sleep(self.heartbeat_interval)

    async def _check_loop(self):
        """Periodically check node health using phi accrual."""
        await asyncio.sleep(2.0)  
        while self._running:
            try:
                for peer in self.bus.get_alive_peers():
                    is_alive_now = self._phi_detector.is_alive(peer.node_id)
                    was_alive = self._node_states.get(peer.node_id, True)

                    if was_alive and not is_alive_now:
                        logger.warning(
                            "Node failure detected",
                            failed_node=peer.node_id,
                            phi=self._phi_detector.phi(peer.node_id)
                        )
                        peer.mark_dead()
                        for cb in self._on_failure_callbacks:
                            asyncio.create_task(cb(peer.node_id))

                    elif not was_alive and is_alive_now:
                        logger.info("Node recovered", node=peer.node_id)
                        peer.mark_alive()
                        for cb in self._on_recovery_callbacks:
                            asyncio.create_task(cb(peer.node_id))

                    self._node_states[peer.node_id] = is_alive_now

            except Exception as e:
                logger.error("Check loop error", error=str(e))

            await asyncio.sleep(1.0)