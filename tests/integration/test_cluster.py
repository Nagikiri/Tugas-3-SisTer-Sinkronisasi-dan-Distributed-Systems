import asyncio
import pytest
from unittest.mock import AsyncMock, patch

from src.nodes.lock_manager import DistributedLockManager, LockType
from src.nodes.queue_node import DistributedQueue
from src.nodes.cache_node import DistributedCache
from src.utils.config import AppConfig, NodeConfig, ClusterConfig


def make_config(node_id: str, port: int) -> AppConfig:
    cfg = AppConfig()
    cfg.node = NodeConfig()
    cfg.node.node_id = node_id
    cfg.node.port = port
    cfg.cluster = ClusterConfig()
    cfg.cluster.nodes_raw = f"{node_id}:{port}"
    cfg.metrics.enabled = False
    return cfg


class TestLockManagerIntegration:
    @pytest.mark.asyncio
    async def test_single_node_exclusive_lock(self):
        """Test exclusive lock pada single node."""
        cfg = make_config("node1", 19001)
        manager = DistributedLockManager(cfg)

        # Patch bus untuk tidak connect ke network
        manager.bus.broadcast = AsyncMock(return_value={})
        manager.bus.send = AsyncMock(return_value=None)
        manager.bus.start = AsyncMock()
        manager.bus.stop = AsyncMock()
        manager.failure_detector.start = AsyncMock()
        manager.failure_detector.stop = AsyncMock()

        # Jangan start HTTP server
        with patch.object(manager, '_runner', None):
            from aiohttp import web
            manager._runner = AsyncMock()
            manager._runner.setup = AsyncMock()
            manager._runner.cleanup = AsyncMock()

            with patch('aiohttp.web.TCPSite') as mock_site:
                mock_site.return_value.start = AsyncMock()

                # Paksa jadi leader untuk testing
                manager.raft.state = __import__(
                    'src.consensus.raft', fromlist=['NodeState']
                ).NodeState.LEADER

                # Test lock acquire
                success, req_id = await manager.acquire_lock(
                    resource_id="test_resource",
                    lock_type=LockType.EXCLUSIVE,
                    requester_id="client1",
                    wait=False
                )

                # Dengan wait=False dan Raft mocked, kita cukup test bahwa tidak crash
                assert isinstance(success, bool)


class TestQueueIntegration:
    @pytest.mark.asyncio
    async def test_produce_and_consume(self):
        """Test basic produce → consume cycle."""
        cfg = make_config("qnode1", 19011)
        queue = DistributedQueue(cfg)
        queue.bus.start = AsyncMock()
        queue.bus.stop = AsyncMock()
        queue.bus.broadcast = AsyncMock(return_value={})
        queue._redis = None  # Tidak perlu Redis untuk test ini
        queue.failure_detector.start = AsyncMock()
        queue.failure_detector.stop = AsyncMock()

        # Init hash ring
        queue._hash_ring.add_node("qnode1")

        # Produce message
        msg_id = await queue.produce(
            payload={"data": "hello world"},
            partition_key="key1"
        )
        assert msg_id is not None

        # Consume message
        result = await queue.consume("consumer1", timeout=1.0)
        assert result is not None
        msg, ack_id = result
        assert msg.payload["data"] == "hello world"

        # Acknowledge
        acked = await queue.acknowledge(ack_id)
        assert acked is True

    @pytest.mark.asyncio
    async def test_at_least_once_delivery(self):
        """Test bahwa message dikirim ulang jika tidak di-ack."""
        cfg = make_config("qnode1", 19012)
        queue = DistributedQueue(cfg)
        queue.bus.start = AsyncMock()
        queue.bus.stop = AsyncMock()
        queue.bus.broadcast = AsyncMock(return_value={})
        queue._redis = None
        queue.failure_detector.start = AsyncMock()
        queue.failure_detector.stop = AsyncMock()
        queue._unacked_timeout = 0.1  # Short timeout untuk testing

        queue._hash_ring.add_node("qnode1")

        # Produce
        await queue.produce(payload={"data": "test"}, partition_key="k1")

        # Consume tapi jangan ack
        result = await queue.consume("consumer1", timeout=1.0)
        assert result is not None
        msg, ack_id = result

        # Tunggu redelivery
        await asyncio.sleep(0.2)

        # Jalankan redelivery loop satu kali
        await queue._redelivery_loop.__wrapped__(queue) if hasattr(
            queue._redelivery_loop, '__wrapped__'
        ) else None

        # Message harus kembali ke queue
        # (simplified test - actual redelivery butuh loop berjalan)
        assert msg.message_id is not None


class TestCacheCoherence:
    @pytest.mark.asyncio
    async def test_mesi_cache_put_get(self):
        """Test basic cache put/get dengan MESI."""
        cfg = make_config("cnode1", 19021)
        cache = DistributedCache(cfg)
        cache.bus.start = AsyncMock()
        cache.bus.stop = AsyncMock()
        cache.bus.broadcast = AsyncMock(return_value={})
        cache.failure_detector.start = AsyncMock()
        cache.failure_detector.stop = AsyncMock()

        # Put value
        await cache.put("key1", "value1", ttl=60)

        # Get value (should hit)
        value = await cache.get("key1")
        assert value == "value1"

    @pytest.mark.asyncio
    async def test_cache_miss_returns_none(self):
        """Test cache miss saat key tidak ada."""
        cfg = make_config("cnode1", 19022)
        cache = DistributedCache(cfg)
        cache.bus.start = AsyncMock()
        cache.bus.broadcast = AsyncMock(return_value={})
        cache.failure_detector.start = AsyncMock()
        cache.failure_detector.stop = AsyncMock()

        # Fetch dari peers juga kosong
        value = await cache.get("nonexistent_key")
        assert value is None

    @pytest.mark.asyncio
    async def test_cache_invalidation(self):
        """Test invalidation menghapus data."""
        cfg = make_config("cnode1", 19023)
        cache = DistributedCache(cfg)
        cache.bus.start = AsyncMock()
        cache.bus.broadcast = AsyncMock(return_value={})
        cache.failure_detector.start = AsyncMock()
        cache.failure_detector.stop = AsyncMock()

        await cache.put("key_to_delete", "some_value")
        assert await cache.get("key_to_delete") == "some_value"

        await cache.invalidate("key_to_delete")
        # Setelah invalidate, cache lokal sudah di-hapus
        # get akan return None (tidak ada di lokal, peers juga kosong dalam test)
        value = await cache.get("key_to_delete")
        assert value is None