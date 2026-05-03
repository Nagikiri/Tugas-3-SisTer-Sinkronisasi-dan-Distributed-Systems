"""
Unit tests untuk Raft Consensus Algorithm.
"""

import asyncio
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from src.consensus.raft import RaftNode, NodeState, LogEntry
from src.communication.message_passing import MessageBus, Message, MessageType
from src.utils.metrics import MetricsCollector


@pytest.fixture
def mock_bus():
    bus = AsyncMock(spec=MessageBus)
    bus.get_alive_peers.return_value = []
    # FIX: Configure broadcast untuk return dict, bukan coroutine!
    bus.broadcast.return_value = {}  # ← Default empty responses
    return bus


@pytest.fixture
def mock_metrics():
    return MagicMock(spec=MetricsCollector)


@pytest.fixture
def raft_node(mock_bus, mock_metrics):
    node = RaftNode(
        node_id="node1",
        peers=["node1", "node2", "node3"],
        message_bus=mock_bus,
        metrics=mock_metrics
    )
    return node


class TestRaftInitialization:
    def test_initial_state(self, raft_node):
        assert raft_node.state == NodeState.FOLLOWER
        assert raft_node.current_term == 0
        assert raft_node.voted_for is None
        assert raft_node.log == []
        assert raft_node.commit_index == 0

    def test_is_not_leader_initially(self, raft_node):
        assert not raft_node.is_leader


class TestLeaderElection:
    @pytest.mark.asyncio
    async def test_start_election_increments_term(self, raft_node):
        initial_term = raft_node.current_term
        await raft_node._start_election()
        assert raft_node.current_term == initial_term + 1

    @pytest.mark.asyncio
    async def test_start_election_votes_for_self(self, raft_node):
        await raft_node._start_election()
        assert raft_node.node_id in raft_node.votes_received
        assert raft_node.voted_for == raft_node.node_id

    @pytest.mark.asyncio
    async def test_become_leader_with_majority(self, raft_node):
        """Node harus menjadi leader setelah mendapat majority votes."""
        await raft_node._start_election()
        # Simulate vote responses dari 2 node lain (total 3/3)
        await raft_node._handle_vote_response(Message(
            type=MessageType.VOTE_RESPONSE,
            sender_id="node2",
            payload={
                "term": raft_node.current_term,
                "vote_granted": True,
                "voter_id": "node2"
            }
        ))
        # 2 votes (self + node2) out of 3 = majority
        assert raft_node.state == NodeState.LEADER

    @pytest.mark.asyncio
    async def test_step_down_on_higher_term(self, raft_node):
        """Node harus step down jika melihat term yang lebih tinggi."""
        raft_node.state = NodeState.CANDIDATE
        raft_node.current_term = 2
        raft_node._step_down(5)
        assert raft_node.state == NodeState.FOLLOWER
        assert raft_node.current_term == 5


class TestVoteRequest:
    @pytest.mark.asyncio
    async def test_grant_vote_to_newer_candidate(self, raft_node):
        """Grant vote ke candidate dengan term lebih besar."""
        result = await raft_node._handle_vote_request(Message(
            type=MessageType.VOTE_REQUEST,
            sender_id="node2",
            payload={
                "candidate_id": "node2",
                "term": 5,
                "last_log_index": 0,
                "last_log_term": 0
            }
        ))
        assert result["vote_granted"] is True

    @pytest.mark.asyncio
    async def test_deny_vote_to_older_candidate(self, raft_node):
        """Deny vote ke candidate dengan term lebih kecil."""
        raft_node.current_term = 10
        result = await raft_node._handle_vote_request(Message(
            type=MessageType.VOTE_REQUEST,
            sender_id="node2",
            payload={
                "candidate_id": "node2",
                "term": 5,
                "last_log_index": 0,
                "last_log_term": 0
            }
        ))
        assert result["vote_granted"] is False

    @pytest.mark.asyncio
    async def test_only_vote_once_per_term(self, raft_node):
        """Node hanya bisa vote sekali per term."""
        # First vote
        await raft_node._handle_vote_request(Message(
            type=MessageType.VOTE_REQUEST,
            sender_id="node2",
            payload={
                "candidate_id": "node2",
                "term": 1,
                "last_log_index": 0,
                "last_log_term": 0
            }
        ))
        # Second vote attempt same term
        result = await raft_node._handle_vote_request(Message(
            type=MessageType.VOTE_REQUEST,
            sender_id="node3",
            payload={
                "candidate_id": "node3",
                "term": 1,
                "last_log_index": 0,
                "last_log_term": 0
            }
        ))
        assert result["vote_granted"] is False


class TestLogReplication:
    @pytest.mark.asyncio
    async def test_append_entries_heartbeat(self, raft_node):
        """Handle heartbeat (empty append entries)."""
        result = await raft_node._handle_append_entries(Message(
            type=MessageType.APPEND_ENTRIES,
            sender_id="node2",
            payload={
                "term": 1,
                "leader_id": "node2",
                "prev_log_index": 0,
                "prev_log_term": 0,
                "entries": [],
                "leader_commit": 0
            }
        ))
        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_append_entries_consistency_check(self, raft_node):
        """Tolak AppendEntries jika prevLogIndex tidak cocok."""
        result = await raft_node._handle_append_entries(Message(
            type=MessageType.APPEND_ENTRIES,
            sender_id="node2",
            payload={
                "term": 1,
                "leader_id": "node2",
                "prev_log_index": 5,  # Kita tidak punya sampai index 5
                "prev_log_term": 1,
                "entries": [],
                "leader_commit": 0
            }
        ))
        assert result["success"] is False

    @pytest.mark.asyncio
    async def test_log_entry_committed_after_majority(self, raft_node):
        """Entry harus di-commit setelah majority acknowledgement."""
        # Jadi leader dulu
        raft_node.state = NodeState.LEADER
        raft_node.current_term = 1
        raft_node.peers = ["node1", "node2", "node3"]
        raft_node.match_index = {"node2": 0, "node3": 0}

        # Submit command
        entry = LogEntry(index=1, term=1, command={"op": "set", "key": "x", "value": 1})
        raft_node.log.append(entry)

        # Simulate acknowledgement dari node2 (1 follower = majority with leader)
        raft_node.match_index["node2"] = 1
        await raft_node._update_commit_index()
        assert raft_node.commit_index == 1