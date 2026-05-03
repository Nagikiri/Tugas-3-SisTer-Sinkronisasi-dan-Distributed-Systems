import asyncio
import random
import time
import json
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple
from dataclasses import dataclass, field

import structlog

from src.communication.message_passing import MessageBus, Message, MessageType
from src.utils.config import config
from src.utils.metrics import MetricsCollector

logger = structlog.get_logger(__name__)


class NodeState(str, Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class LogEntry:
    """Satu entry dalam Raft log."""
    index: int
    term: int
    command: Dict[str, Any]
    committed: bool = False

    def to_dict(self) -> dict:
        return {
            "index": self.index,
            "term": self.term,
            "command": self.command,
            "committed": self.committed
        }

    @classmethod
    def from_dict(cls, d: dict) -> "LogEntry":
        return cls(**d)


class RaftNode:

    def __init__(
        self,
        node_id: str,
        peers: List[str],
        message_bus: MessageBus,
        metrics: MetricsCollector
    ):
        self.node_id = node_id
        self.peers = peers
        self.bus = message_bus
        self.metrics = metrics

        # ── Persistent State (harus disimpan ke stable storage) ──────────────
        self.current_term: int = 0
        self.voted_for: Optional[str] = None
        self.log: List[LogEntry] = []  # Index 0 = dummy entry

        # ── Volatile State ────────────────────────────────────────────────────
        self.commit_index: int = 0       # Highest log index known to be committed
        self.last_applied: int = 0       # Highest log index applied to state machine

        # ── Leader Volatile State ─────────────────────────────────────────────
        self.next_index: Dict[str, int] = {}   # next log index to send each follower
        self.match_index: Dict[str, int] = {}  # highest log index replicated on each follower

        # ── Node State ────────────────────────────────────────────────────────
        self.state: NodeState = NodeState.FOLLOWER
        self.current_leader: Optional[str] = None
        self.votes_received: set = set()
        self.election_failure_count: int = 0  # Track berapa kali election gagal berturut-turut

        # ── Timing ───────────────────────────────────────────────────────────
        self._election_timeout = self._random_election_timeout()
        self._last_heartbeat_time: float = time.time()
        self._heartbeat_interval: float = config.raft.heartbeat_interval / 1000.0

        # ── State Machine (aplikasi dari log) ────────────────────────────────
        self._state_machine: Dict[str, Any] = {}

        # ── Callbacks ─────────────────────────────────────────────────────────
        self._on_commit_callbacks: list = []

        # ── Tasks ─────────────────────────────────────────────────────────────
        self._running = False
        self._tasks: List[asyncio.Task] = []

        # Register handlers
        self.bus.register_handler(MessageType.VOTE_REQUEST, self._handle_vote_request)
        self.bus.register_handler(MessageType.VOTE_RESPONSE, self._handle_vote_response)
        self.bus.register_handler(MessageType.APPEND_ENTRIES, self._handle_append_entries)
        self.bus.register_handler(MessageType.APPEND_ENTRIES_RESPONSE, self._handle_append_entries_response)

    def _random_election_timeout(self) -> float:
        """Random timeout antara min dan max (dalam detik)."""
        min_t = config.raft.election_timeout_min / 1000.0
        max_t = config.raft.election_timeout_max / 1000.0
        return random.uniform(min_t, max_t)

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def start(self):
        self._running = True
        # Initialize next_index and match_index for all peers
        for peer_id in self.peers:
            if peer_id != self.node_id:
                self.next_index[peer_id] = len(self.log) + 1
                self.match_index[peer_id] = 0
        
        # Start with initial delay to let network stabilize
        self._tasks.append(asyncio.create_task(self._initial_startup_delay()))
        self._tasks.append(asyncio.create_task(self._election_timer_loop()))
        self._tasks.append(asyncio.create_task(self._leader_heartbeat_loop()))
        self._tasks.append(asyncio.create_task(self._apply_committed_entries_loop()))
        logger.info("RaftNode started", node_id=self.node_id, state=self.state)

    async def _initial_startup_delay(self):
        """Wait before starting elections to let network stabilize."""
        await asyncio.sleep(1.0)
        logger.info("Initial startup delay complete", node_id=self.node_id)

    async def stop(self):
        self._running = False
        for task in self._tasks:
            task.cancel()
        logger.info("RaftNode stopped", node_id=self.node_id)

    # ── Public API ────────────────────────────────────────────────────────────

    @property
    def is_leader(self) -> bool:
        return self.state == NodeState.LEADER

    def on_commit(self, callback):
        """Register callback yang dipanggil saat entry di-commit."""
        self._on_commit_callbacks.append(callback)

    async def submit_command(self, command: Dict[str, Any]) -> Tuple[bool, Optional[int]]:

        if not self.is_leader:
            return False, None

        index = len(self.log) + 1
        entry = LogEntry(index=index, term=self.current_term, command=command)
        self.log.append(entry)

        logger.debug(
            "Command submitted",
            node_id=self.node_id,
            index=index,
            term=self.current_term
        )

        # Replicate ke followers
        await self._replicate_log()
        return True, index

    async def wait_for_commit(self, index: int, timeout: float = 5.0) -> bool:
        """Wait sampai log entry di-index tertentu di-commit."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.commit_index >= index:
                return True
            await asyncio.sleep(0.01)
        return False

    def get_state(self) -> dict:
        return {
            "node_id": self.node_id,
            "state": self.state.value,
            "current_term": self.current_term,
            "current_leader": self.current_leader,
            "log_length": len(self.log),
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "peers": self.peers,
            "voted_for": self.voted_for,
        }

    # ── Election Timer Loop ───────────────────────────────────────────────────

    async def _election_timer_loop(self):
        """Check election timeout and start election if needed."""
        # Initial delay sebelum pertama kali check election timeout
        await asyncio.sleep(random.uniform(0.5, 1.5))
        
        while self._running:
            await asyncio.sleep(0.01)  # Check setiap 10ms

            if self.state == NodeState.LEADER:
                continue

            elapsed = time.time() - self._last_heartbeat_time
            if elapsed >= self._election_timeout:
                logger.info(
                    "Election timeout, starting election",
                    node_id=self.node_id,
                    elapsed=round(elapsed, 3),
                    term=self.current_term,
                    failures=self.election_failure_count
                )
                await self._start_election()
                
                # Jika masih CANDIDATE setelah election attempt, berarti gagal
                # Tambah backoff untuk cegah thundering herd
                if self.state == NodeState.CANDIDATE:
                    self.election_failure_count += 1
                    backoff_ms = min(100 * self.election_failure_count, 500)  # Max 0.5s backoff
                    await asyncio.sleep(backoff_ms / 1000.0)

    # ── Leader Heartbeat Loop ─────────────────────────────────────────────────

    async def _leader_heartbeat_loop(self):
        """Leader mengirim heartbeat ke semua followers secara periodik."""
        while self._running:
            if self.state == NodeState.LEADER:
                await self._send_heartbeats()
            await asyncio.sleep(self._heartbeat_interval)

    # ── Apply Committed Entries ───────────────────────────────────────────────

    async def _apply_committed_entries_loop(self):
        """Apply committed log entries ke state machine."""
        while self._running:
            while self.last_applied < self.commit_index:
                self.last_applied += 1
                entry = self.log[self.last_applied - 1]
                entry.committed = True
                await self._apply_to_state_machine(entry)
            await asyncio.sleep(0.01)

    async def _apply_to_state_machine(self, entry: LogEntry):
        """Apply log entry ke state machine."""
        cmd = entry.command
        op = cmd.get("op")

        if op == "set":
            self._state_machine[cmd["key"]] = cmd["value"]
        elif op == "delete":
            self._state_machine.pop(cmd.get("key"), None)

        logger.debug(
            "Applied to state machine",
            index=entry.index,
            op=op
        )

        # Notify callbacks
        for cb in self._on_commit_callbacks:
            try:
                await cb(entry)
            except Exception as e:
                logger.error("Commit callback error", error=str(e))

    # ── Election ──────────────────────────────────────────────────────────────

    async def _start_election(self):
        """Mulai leader election."""
        self.state = NodeState.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self.votes_received = {self.node_id}
        self._election_timeout = self._random_election_timeout()
        self._last_heartbeat_time = time.time()
        
        # Add jitter sebelum broadcast vote request
        # Supaya tidak semua node kirim vote request bersamaan
        await asyncio.sleep(random.uniform(0.05, 0.15))

        self.metrics.record_raft_election()
        self.metrics.set_raft_term(self.current_term)
        self.metrics.set_raft_leader(False)

        logger.info(
            "Starting election",
            node_id=self.node_id,
            term=self.current_term,
            peers_count=len([p for p in self.peers if p != self.node_id])
        )

        last_log_index = len(self.log)
        last_log_term = self.log[-1].term if self.log else 0

        msg = Message(
            type=MessageType.VOTE_REQUEST,
            sender_id=self.node_id,
            term=self.current_term,
            payload={
                "candidate_id": self.node_id,
                "term": self.current_term,
                "last_log_index": last_log_index,
                "last_log_term": last_log_term
            }
        )
        
        # Broadcast dan PROCESS responses dengan benar!
        results = await self.bus.broadcast(msg, exclude=[self.node_id])
        
        # 🔥 CRITICAL FIX: Process setiap vote response!
        for peer_id, response in results.items():
            if response is not None:
                term = response.get("term", 0)
                granted = response.get("vote_granted", False)
                voter_id = response.get("voter_id", peer_id)
                
                # Update term jika voter lebih tinggi
                if term > self.current_term:
                    logger.info(
                        "Vote response with higher term, stepping down",
                        current_term=self.current_term,
                        response_term=term,
                        voter=voter_id
                    )
                    self._step_down(term)
                    return  # Stop election jika ada term lebih tinggi
                
                # Jika grant dan masih CANDIDATE, tambah vote
                if granted and self.state == NodeState.CANDIDATE:
                    self.votes_received.add(voter_id)
                    majority = len(self.peers) // 2 + 1
                    
                    logger.debug(
                        "Vote granted",
                        voter=voter_id,
                        votes_count=len(self.votes_received),
                        majority=majority,
                        term=self.current_term
                    )
                    
                    # Check jika sudah cukup votes
                    if len(self.votes_received) >= majority:
                        logger.info(
                            "Election won! Became leader",
                            node_id=self.node_id,
                            term=self.current_term,
                            votes=len(self.votes_received),
                            majority=majority
                        )
                        await self._become_leader()
                        return
        
        logger.info(
            "Election broadcast complete",
            node_id=self.node_id,
            term=self.current_term,
            votes_received=len(self.votes_received),
            responses_processed=sum(1 for r in results.values() if r is not None)
        )

    # ── Message Handlers ──────────────────────────────────────────────────────

    async def _handle_vote_request(self, msg: Message) -> dict:
        payload = msg.payload
        candidate_term = payload["term"]
        candidate_id = payload["candidate_id"]
        last_log_index = payload["last_log_index"]
        last_log_term = payload["last_log_term"]

        # Update term jika candidate lebih baru
        if candidate_term > self.current_term:
            self._step_down(candidate_term)

        grant = False
        if candidate_term < self.current_term:
            grant = False
        elif (self.voted_for is None or self.voted_for == candidate_id):
            # Check log up-to-date
            my_last_term = self.log[-1].term if self.log else 0
            my_last_index = len(self.log)

            log_ok = (
                last_log_term > my_last_term or
                (last_log_term == my_last_term and last_log_index >= my_last_index)
            )
            if log_ok:
                grant = True
                self.voted_for = candidate_id
                self._last_heartbeat_time = time.time()

        logger.debug(
            "Vote request",
            from_=candidate_id,
            term=candidate_term,
            granted=grant,
            my_term=self.current_term
        )

        return {
            "term": self.current_term,
            "vote_granted": grant,
            "voter_id": self.node_id
        }

    async def _handle_vote_response(self, msg: Message) -> dict:
        """Handle vote response dari peer."""
        payload = msg.payload
        term = payload.get("term", 0)
        granted = payload.get("vote_granted", False)
        voter_id = payload.get("voter_id", msg.sender_id)

        if term > self.current_term:
            self._step_down(term)
            return {}

        if self.state != NodeState.CANDIDATE:
            return {}

        if granted:
            self.votes_received.add(voter_id)
            # Majority calculation: len(self.peers) includes self, so majority = peers//2 + 1
            majority = len(self.peers) // 2 + 1
            logger.debug(
                "Vote received",
                voter=voter_id,
                votes=len(self.votes_received),
                needed=majority
            )

            if len(self.votes_received) >= majority:
                await self._become_leader()

        return {}

    async def _handle_append_entries(self, msg: Message) -> dict:
        payload = msg.payload
        leader_term = payload["term"]
        leader_id = payload["leader_id"]
        prev_log_index = payload["prev_log_index"]
        prev_log_term = payload["prev_log_term"]
        entries_data = payload.get("entries", [])
        leader_commit = payload["leader_commit"]

        # Update heartbeat (penting untuk election timer)
        self._last_heartbeat_time = time.time()

        if leader_term < self.current_term:
            return {"term": self.current_term, "success": False, "node_id": self.node_id}

        if leader_term > self.current_term:
            self._step_down(leader_term)

        if self.state != NodeState.FOLLOWER:
            self._step_down(leader_term)

        self.current_leader = leader_id

        # Check consistency dengan prevLogIndex
        if prev_log_index > 0:
            if prev_log_index > len(self.log):
                return {"term": self.current_term, "success": False, "node_id": self.node_id}
            if self.log[prev_log_index - 1].term != prev_log_term:
                # Hapus conflicting entry dan setelahnya
                self.log = self.log[:prev_log_index - 1]
                return {"term": self.current_term, "success": False, "node_id": self.node_id}

        # Append entries baru
        entries = [LogEntry.from_dict(e) for e in entries_data]
        for i, entry in enumerate(entries):
            idx = prev_log_index + i  # 0-based index ke log array
            if idx < len(self.log):
                if self.log[idx].term != entry.term:
                    self.log = self.log[:idx]
                    self.log.append(entry)
            else:
                self.log.append(entry)

        # Update commit index
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, len(self.log))

        return {
            "term": self.current_term,
            "success": True,
            "node_id": self.node_id,
            "match_index": len(self.log)
        }

    async def _handle_append_entries_response(self, msg: Message) -> dict:
        """Handle response dari AppendEntries (hanya diproses oleh Leader)."""
        if self.state != NodeState.LEADER:
            return {}

        payload = msg.payload
        follower_id = payload.get("node_id", msg.sender_id)
        success = payload.get("success", False)
        term = payload.get("term", 0)
        match_index = payload.get("match_index", 0)

        if term > self.current_term:
            self._step_down(term)
            return {}

        if success:
            self.match_index[follower_id] = match_index
            self.next_index[follower_id] = match_index + 1
            await self._update_commit_index()
        else:
            # Decrement next_index dan coba lagi
            if follower_id in self.next_index:
                self.next_index[follower_id] = max(1, self.next_index[follower_id] - 1)

        return {}

    # ── Leader Methods ────────────────────────────────────────────────────────

    async def _become_leader(self):
        """Transisi ke state Leader."""
        self.state = NodeState.LEADER
        self.current_leader = self.node_id
        self.election_failure_count = 0  # Reset failure counter saat sukses jadi leader

        # Initialize leader state
        log_length = len(self.log)
        for peer_id in self.peers:
            if peer_id != self.node_id:
                self.next_index[peer_id] = log_length + 1
                self.match_index[peer_id] = 0

        self.metrics.set_raft_leader(True)
        logger.info(
            "Became LEADER",
            node_id=self.node_id,
            term=self.current_term,
            log_length=log_length
        )

        # Kirim heartbeat segera
        await self._send_heartbeats()

    async def _send_heartbeats(self):
        """Kirim AppendEntries (heartbeat) ke semua followers."""
        for peer_id in self.peers:
            if peer_id != self.node_id:
                asyncio.create_task(self._send_append_entries(peer_id))

    async def _replicate_log(self):
        """Replicate log ke semua followers."""
        tasks = []
        for peer_id in self.peers:
            if peer_id != self.node_id:
                tasks.append(self._send_append_entries(peer_id))
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _send_append_entries(self, peer_id: str):
        """Kirim AppendEntries ke satu peer."""
        if not self.is_leader:
            return

        next_idx = self.next_index.get(peer_id, len(self.log) + 1)
        prev_log_index = next_idx - 1
        prev_log_term = 0

        if prev_log_index > 0 and prev_log_index <= len(self.log):
            prev_log_term = self.log[prev_log_index - 1].term

        entries = []
        if next_idx <= len(self.log):
            entries = [e.to_dict() for e in self.log[next_idx - 1:]]

        msg = Message(
            type=MessageType.APPEND_ENTRIES,
            sender_id=self.node_id,
            term=self.current_term,
            payload={
                "term": self.current_term,
                "leader_id": self.node_id,
                "prev_log_index": prev_log_index,
                "prev_log_term": prev_log_term,
                "entries": entries,
                "leader_commit": self.commit_index
            }
        )

        response = await self.bus.send(peer_id, msg)
        if response:
            # Process response inline
            await self._handle_append_entries_response(
                Message(
                    type=MessageType.APPEND_ENTRIES_RESPONSE,
                    sender_id=peer_id,
                    payload=response
                )
            )

    async def _update_commit_index(self):
        for n in range(len(self.log), self.commit_index, -1):
            if self.log[n - 1].term == self.current_term:
                # Count nodes yang sudah punya entry ini
                count = 1  # Leader sendiri
                for peer_id in self.peers:
                    if peer_id != self.node_id:
                        if self.match_index.get(peer_id, 0) >= n:
                            count += 1

                # Majority: len(self.peers) sudah include self, jadi // 2 + 1
                # Contoh: 3 nodes → 3//2+1 = 2 votes diperlukan
                majority = len(self.peers) // 2 + 1
                if count >= majority:
                    self.commit_index = n
                    logger.debug(
                        "Commit index updated",
                        commit_index=n,
                        replicated_count=count,
                        majority=majority
                    )
                    break

    # ── Utility ───────────────────────────────────────────────────────────────

    def _step_down(self, new_term: int):
        """Kembali ke Follower state dengan term baru."""
        self.current_term = new_term
        self.voted_for = None
        self.state = NodeState.FOLLOWER
        self._last_heartbeat_time = time.time()
        self.election_failure_count = 0  # Reset failure counter saat kembali follower
        self.metrics.set_raft_term(new_term)
        self.metrics.set_raft_leader(False)
        logger.info(
            "Stepped down to FOLLOWER",
            node_id=self.node_id,
            term=new_term
        )