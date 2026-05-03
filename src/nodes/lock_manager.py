import asyncio
import time
import uuid
from enum import Enum
from typing import Dict, List, Optional, Set, Tuple
from dataclasses import dataclass, field

import structlog

from src.nodes.base_node import BaseNode
from src.consensus.raft import RaftNode, LogEntry
from src.communication.message_passing import Message, MessageType
from src.utils.config import AppConfig, config
from src.utils.metrics import MetricsCollector

logger = structlog.get_logger(__name__)


class LockType(str, Enum):
    SHARED = "shared"       # Multiple readers allowed
    EXCLUSIVE = "exclusive" # Single writer


class LockState(str, Enum):
    PENDING = "pending"
    GRANTED = "granted"
    DENIED = "denied"
    RELEASED = "released"


@dataclass
class LockRequest:
    request_id: str
    resource_id: str
    lock_type: LockType
    requester_id: str
    timestamp: float = field(default_factory=time.time)
    state: LockState = LockState.PENDING
    timeout: float = 30.0  # Lock expires after 30s

    @property
    def is_expired(self) -> bool:
        return time.time() - self.timestamp > self.timeout


@dataclass
class LockEntry:
    """Mewakili lock yang sedang aktif pada sebuah resource."""
    resource_id: str
    lock_type: LockType
    holders: Set[str] = field(default_factory=set)
    waiters: List[str] = field(default_factory=list)  # Ordered wait queue
    granted_at: float = field(default_factory=time.time)


class WaitForGraph:

    def __init__(self):
        self._edges: Dict[str, Set[str]] = {}  # requester → holders

    def add_edge(self, requester: str, holder: str):
        if requester not in self._edges:
            self._edges[requester] = set()
        self._edges[requester].add(holder)

    def remove_node(self, node_id: str):
        """Remove node dari graph."""
        self._edges.pop(node_id, None)
        for edges in self._edges.values():
            edges.discard(node_id)

    def has_cycle(self) -> Optional[List[str]]:
        visited: Set[str] = set()
        rec_stack: Set[str] = set()
        path: List[str] = []

        def dfs(node: str) -> Optional[List[str]]:
            visited.add(node)
            rec_stack.add(node)
            path.append(node)

            for neighbor in self._edges.get(node, set()):
                if neighbor not in visited:
                    result = dfs(neighbor)
                    if result:
                        return result
                elif neighbor in rec_stack:
                    # Found cycle
                    cycle_start = path.index(neighbor)
                    return path[cycle_start:] + [neighbor]

            rec_stack.discard(node)
            path.pop()
            return None

        for node in list(self._edges.keys()):
            if node not in visited:
                result = dfs(node)
                if result:
                    return result
        return None

    def get_deadlock_victim(self, cycle: List[str]) -> str:
        return cycle[0]


class DistributedLockManager(BaseNode):

    def __init__(self, app_config: Optional[AppConfig] = None):
        super().__init__(app_config)
        self.cfg = app_config or config

        # Lock state (replicated via Raft)
        self._locks: Dict[str, LockEntry] = {}  # resource_id → LockEntry
        self._pending_requests: Dict[str, LockRequest] = {}  # request_id → LockRequest

        # Wait-For Graph untuk deadlock detection
        self._wait_for_graph = WaitForGraph()

        # Raft node
        peer_ids = [n["id"] for n in self.cfg.cluster.nodes if n["id"] != self.node_id]
        self.raft = RaftNode(
            node_id=self.node_id,
            peers=[n["id"] for n in self.cfg.cluster.nodes],
            message_bus=self.bus,
            metrics=self.metrics
        )
        self.raft.on_commit(self._on_raft_commit)

        # Register message handlers
        self.bus.register_handler(MessageType.LOCK_REQUEST, self._handle_lock_request)
        self.bus.register_handler(MessageType.LOCK_RELEASE, self._handle_lock_release)
        self.bus.register_handler(MessageType.DEADLOCK_PROBE, self._handle_deadlock_probe)

        # Futures untuk menunggu lock grant
        self._lock_futures: Dict[str, asyncio.Future] = {}

    async def on_start(self):
        await self.raft.start()
        asyncio.create_task(self._deadlock_detection_loop())
        asyncio.create_task(self._lock_expiry_loop())
        logger.info("DistributedLockManager started", node_id=self.node_id)

    async def on_stop(self):
        await self.raft.stop()

    # ── Public Lock API ───────────────────────────────────────────────────────

    async def acquire_lock(
        self,
        resource_id: str,
        lock_type: LockType,
        requester_id: str,
        timeout: float = 30.0,
        wait: bool = True
    ) -> Tuple[bool, Optional[str]]:
        """
        Acquire distributed lock.

        Returns: (success, request_id)
        """
        start = time.time()
        request_id = str(uuid.uuid4())

        request = LockRequest(
            request_id=request_id,
            resource_id=resource_id,
            lock_type=lock_type,
            requester_id=requester_id,
            timeout=timeout
        )

        # Jika bukan leader, forward ke leader
        if not self.raft.is_leader:
            return await self._forward_to_leader(request)

        # Submit ke Raft log
        command = {
            "op": "lock_request",
            "request": {
                "request_id": request_id,
                "resource_id": resource_id,
                "lock_type": lock_type.value,
                "requester_id": requester_id,
                "timeout": timeout
            }
        }

        success, index = await self.raft.submit_command(command)
        if not success:
            self.metrics.record_lock_request(lock_type.value, "failed")
            return False, None

        # Tunggu commit
        committed = await self.raft.wait_for_commit(index, timeout=5.0)
        if not committed:
            self.metrics.record_lock_request(lock_type.value, "timeout")
            return False, None

        # Tunggu lock granted (atau timeout)
        if wait:
            future = asyncio.get_running_loop().create_future()
            self._lock_futures[request_id] = future
            try:
                granted = await asyncio.wait_for(future, timeout=timeout)
                duration = time.time() - start
                self.metrics.record_lock_duration(lock_type.value, duration)
                if granted:
                    self.metrics.record_lock_request(lock_type.value, "granted")
                else:
                    self.metrics.record_lock_request(lock_type.value, "denied")
                return granted, request_id if granted else None
            except asyncio.TimeoutError:
                self._lock_futures.pop(request_id, None)
                self.metrics.record_lock_request(lock_type.value, "timeout")
                return False, None
        else:
            return True, request_id

    async def release_lock(self, request_id: str, requester_id: str) -> bool:
        """Release a held lock."""
        if not self.raft.is_leader:
            # Forward ke leader
            return False

        command = {
            "op": "lock_release",
            "request_id": request_id,
            "requester_id": requester_id
        }
        success, index = await self.raft.submit_command(command)
        if not success:
            return False
        return await self.raft.wait_for_commit(index, timeout=5.0)

    async def get_lock_state(self) -> dict:
        """Return current lock state."""
        return {
            "locks": {
                rid: {
                    "type": lock.lock_type.value,
                    "holders": list(lock.holders),
                    "waiters": lock.waiters,
                }
                for rid, lock in self._locks.items()
            },
            "pending_count": len(self._pending_requests),
            "active_count": sum(1 for l in self._locks.values() if l.holders)
        }

    # ── Raft Commit Handler ───────────────────────────────────────────────────

    async def _on_raft_commit(self, entry: LogEntry):
        cmd = entry.command
        op = cmd.get("op")

        if op == "lock_request":
            await self._process_lock_request(cmd["request"])
        elif op == "lock_release":
            await self._process_lock_release(
                cmd["request_id"],
                cmd["requester_id"]
            )

    async def _process_lock_request(self, req_data: dict):
        """Process lock request setelah Raft commit."""
        request = LockRequest(
            request_id=req_data["request_id"],
            resource_id=req_data["resource_id"],
            lock_type=LockType(req_data["lock_type"]),
            requester_id=req_data["requester_id"],
            timeout=req_data.get("timeout", 30.0)
        )

        self._pending_requests[request.request_id] = request

        resource_id = request.resource_id
        lock_entry = self._locks.get(resource_id)

        can_grant = self._can_grant(request, lock_entry)

        if can_grant:
            await self._grant_lock(request, lock_entry)
        else:
            # Tambah ke wait queue
            if lock_entry:
                lock_entry.waiters.append(request.request_id)
                # Update Wait-For Graph
                for holder in lock_entry.holders:
                    self._wait_for_graph.add_edge(request.requester_id, holder)

            # Notify: lock pending
            future = self._lock_futures.get(request.request_id)
            if future and not future.done():
                pass  # Biarkan menunggu

    async def _process_lock_release(self, request_id: str, requester_id: str):
        """Process lock release setelah Raft commit."""
        request = self._pending_requests.get(request_id)
        if not request:
            return

        resource_id = request.resource_id
        lock_entry = self._locks.get(resource_id)
        if not lock_entry:
            return

        lock_entry.holders.discard(requester_id)
        self._wait_for_graph.remove_node(requester_id)

        if not lock_entry.holders:
            # Tidak ada yang memegang lock, coba grant ke waiter berikutnya
            await self._process_waiters(resource_id, lock_entry)

        self.metrics.set_active_locks(
            sum(1 for l in self._locks.values() if l.holders)
        )

        # Notify future
        future = self._lock_futures.pop(request_id, None)
        if future and not future.done():
            future.set_result(True)

        del self._pending_requests[request_id]
        logger.debug(
            "Lock released",
            resource=resource_id,
            requester=requester_id
        )

    def _can_grant(
        self,
        request: LockRequest,
        lock_entry: Optional[LockEntry]
    ) -> bool:
        """Check apakah lock bisa langsung diberikan."""
        if lock_entry is None or not lock_entry.holders:
            return True  # Resource bebas

        if request.lock_type == LockType.SHARED:
            # Shared lock bisa diberikan jika tidak ada exclusive holder
            return lock_entry.lock_type == LockType.SHARED and not lock_entry.waiters

        # Exclusive lock: harus tunggu semua holder selesai
        return False

    async def _grant_lock(
        self,
        request: LockRequest,
        lock_entry: Optional[LockEntry]
    ):
        """Grant lock ke requester."""
        resource_id = request.resource_id

        if lock_entry is None:
            lock_entry = LockEntry(
                resource_id=resource_id,
                lock_type=request.lock_type
            )
            self._locks[resource_id] = lock_entry

        lock_entry.holders.add(request.requester_id)
        lock_entry.lock_type = request.lock_type
        request.state = LockState.GRANTED

        self.metrics.set_active_locks(
            sum(1 for l in self._locks.values() if l.holders)
        )

        # Resolve future
        future = self._lock_futures.get(request.request_id)
        if future and not future.done():
            future.set_result(True)

        logger.debug(
            "Lock granted",
            resource=resource_id,
            requester=request.requester_id,
            type=request.lock_type.value
        )

    async def _process_waiters(self, resource_id: str, lock_entry: LockEntry):
        """Proses waiters setelah lock dilepas."""
        while lock_entry.waiters:
            next_request_id = lock_entry.waiters[0]
            next_request = self._pending_requests.get(next_request_id)

            if not next_request or next_request.is_expired:
                lock_entry.waiters.pop(0)
                continue

            if self._can_grant(next_request, lock_entry):
                lock_entry.waiters.pop(0)
                await self._grant_lock(next_request, lock_entry)
            else:
                break

    # ── Deadlock Detection ────────────────────────────────────────────────────

    async def _deadlock_detection_loop(self):
        """Periodik deteksi deadlock menggunakan Wait-For Graph."""
        while self._running:
            try:
                cycle = self._wait_for_graph.has_cycle()
                if cycle:
                    logger.warning("Deadlock detected!", cycle=cycle)
                    victim = self._wait_for_graph.get_deadlock_victim(cycle)
                    await self._resolve_deadlock(victim, cycle)
            except Exception as e:
                logger.error("Deadlock detection error", error=str(e))
            await asyncio.sleep(2.0)

    async def _resolve_deadlock(self, victim: str, cycle: List[str]):
        logger.info("Resolving deadlock", victim=victim, cycle=cycle)
        # Find pending request dari victim
        for req_id, req in list(self._pending_requests.items()):
            if req.requester_id == victim and req.state == LockState.PENDING:
                # Deny lock request
                req.state = LockState.DENIED
                future = self._lock_futures.pop(req_id, None)
                if future and not future.done():
                    future.set_result(False)
                self._wait_for_graph.remove_node(victim)
                logger.info(
                    "Deadlock victim aborted",
                    victim=victim,
                    request_id=req_id
                )
                break

    async def _handle_deadlock_probe(self, msg: Message) -> dict:
        """Handle distributed deadlock probe (untuk multi-node detection)."""
        # Simplified: full distributed deadlock detection
        payload = msg.payload
        probe_id = payload.get("probe_id")
        initiator = payload.get("initiator")
        path = payload.get("path", [])

        if self.node_id in path:
            # Cycle detected!
            logger.warning(
                "Distributed deadlock detected via probe",
                initiator=initiator,
                path=path
            )
            return {"deadlock": True, "cycle": path}

        path.append(self.node_id)
        return {"deadlock": False, "path": path}

    # ── Lock Expiry ───────────────────────────────────────────────────────────

    async def _lock_expiry_loop(self):
        """Periodik cek dan release lock yang expired."""
        while self._running:
            try:
                expired = [
                    req for req in self._pending_requests.values()
                    if req.is_expired and req.state == LockState.GRANTED
                ]
                for req in expired:
                    logger.info(
                        "Lock expired, releasing",
                        request_id=req.request_id,
                        resource=req.resource_id
                    )
                    await self._process_lock_release(
                        req.request_id,
                        req.requester_id
                    )
            except Exception as e:
                logger.error("Lock expiry error", error=str(e))
            await asyncio.sleep(5.0)

    # ── Message Handlers ──────────────────────────────────────────────────────

    async def _handle_lock_request(self, msg: Message) -> dict:
        """Handle lock request dari remote node."""
        payload = msg.payload
        success, request_id = await self.acquire_lock(
            resource_id=payload["resource_id"],
            lock_type=LockType(payload["lock_type"]),
            requester_id=payload["requester_id"],
            timeout=payload.get("timeout", 30.0)
        )
        return {
            "success": success,
            "request_id": request_id,
            "leader": self.raft.current_leader
        }

    async def _handle_lock_release(self, msg: Message) -> dict:
        payload = msg.payload
        success = await self.release_lock(
            payload["request_id"],
            payload["requester_id"]
        )
        return {"success": success}

    async def _forward_to_leader(self, request: LockRequest) -> Tuple[bool, None]:
        """Forward lock request ke current leader."""
        leader_id = self.raft.current_leader
        if not leader_id:
            logger.warning("No leader available")
            return False, None

        msg = Message(
            type=MessageType.LOCK_REQUEST,
            sender_id=self.node_id,
            payload={
                "resource_id": request.resource_id,
                "lock_type": request.lock_type.value,
                "requester_id": request.requester_id,
                "timeout": request.timeout
            }
        )
        response = await self.bus.send(leader_id, msg)
        if response:
            return response.get("success", False), response.get("request_id")
        return False, None

    async def get_state(self) -> dict:
        base = await super().get_state()
        lock_state = await self.get_lock_state()
        raft_state = self.raft.get_state()
        return {**base, "lock_manager": lock_state, "raft": raft_state}