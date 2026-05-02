"""
Unit tests untuk MESI Cache Coherence Protocol.
"""

import pytest
from src.nodes.cache_node import (
    LRUCache, LFUCache, MESIState, CacheLine,
    MESICoherenceProtocol
)


@pytest.fixture
def lru_cache():
    return LRUCache(capacity=3)


@pytest.fixture
def lfu_cache():
    return LFUCache(capacity=3)


@pytest.fixture
def cache_line():
    return CacheLine(key="key1", value="value1", state=MESIState.EXCLUSIVE)


class TestLRUCache:
    def test_basic_put_get(self, lru_cache, cache_line):
        lru_cache.put("key1", cache_line)
        result = lru_cache.get("key1")
        assert result is not None
        assert result.value == "value1"

    def test_eviction_on_capacity(self, lru_cache):
        for i in range(4):
            lru_cache.put(f"key{i}", CacheLine(
                key=f"key{i}", value=i, state=MESIState.EXCLUSIVE
            ))
        # key0 seharusnya sudah di-evict (LRU)
        assert lru_cache.get("key0") is None

    def test_lru_order_maintained(self, lru_cache):
        for i in range(3):
            lru_cache.put(f"key{i}", CacheLine(
                key=f"key{i}", value=i, state=MESIState.EXCLUSIVE
            ))
        # Access key0 (buat dia jadi recently used)
        lru_cache.get("key0")
        # Tambah key3: harusnya evict key1 (LRU sekarang)
        lru_cache.put("key3", CacheLine(key="key3", value=3, state=MESIState.EXCLUSIVE))
        assert lru_cache.get("key1") is None
        assert lru_cache.get("key0") is not None

    def test_invalidate(self, lru_cache, cache_line):
        lru_cache.put("key1", cache_line)
        lru_cache.invalidate("key1")
        assert lru_cache.get("key1") is None

    def test_state_update(self, lru_cache, cache_line):
        lru_cache.put("key1", cache_line)
        lru_cache.update_state("key1", MESIState.SHARED)
        result = lru_cache.get("key1")
        assert result.state == MESIState.SHARED


class TestLFUCache:
    def test_basic_put_get(self, lfu_cache):
        line = CacheLine(key="k1", value="v1", state=MESIState.EXCLUSIVE)
        lfu_cache.put("k1", line)
        result = lfu_cache.get("k1")
        assert result is not None

    def test_lfu_eviction(self, lfu_cache):
        for i in range(3):
            lfu_cache.put(f"k{i}", CacheLine(
                key=f"k{i}", value=i, state=MESIState.EXCLUSIVE
            ))
        # Access k0 dan k1 beberapa kali (buat k2 jadi LFU)
        lfu_cache.get("k0")
        lfu_cache.get("k0")
        lfu_cache.get("k1")
        # Tambah k3: harusnya evict k2 (least frequently used)
        lfu_cache.put("k3", CacheLine(key="k3", value=3, state=MESIState.EXCLUSIVE))
        assert lfu_cache.get("k2") is None
        assert lfu_cache.get("k0") is not None


class TestMESIProtocol:
    @pytest.fixture
    def mesi(self):
        cache = LRUCache(capacity=10)
        return MESICoherenceProtocol("node1", cache)

    def test_read_miss_no_sharers(self, mesi):
        """Read miss tanpa sharer → Exclusive state."""
        state = mesi.on_processor_read("key1", has_other_sharers=False)
        assert state == MESIState.EXCLUSIVE

    def test_read_miss_with_sharers(self, mesi):
        """Read miss dengan sharer → Shared state."""
        state = mesi.on_processor_read("key1", has_other_sharers=True)
        assert state == MESIState.SHARED

    def test_write_always_modified(self, mesi):
        """Write selalu menghasilkan Modified state."""
        state = mesi.on_processor_write("key1")
        assert state == MESIState.MODIFIED

    def test_bus_invalidation(self, mesi):
        """Bus invalidation → state menjadi Invalid."""
        # Masukkan entry dulu
        line = CacheLine(key="key1", value="v", state=MESIState.SHARED)
        mesi.cache.put("key1", line)
        mesi.on_bus_invalidation("key1")
        assert mesi.cache.get("key1") is None  # Sudah di-invalidate

    def test_sharer_tracking(self, mesi):
        mesi.add_sharer("key1", "node2")
        mesi.add_sharer("key1", "node3")
        sharers = mesi.get_sharers("key1")
        assert "node2" in sharers
        assert "node3" in sharers
        mesi.remove_sharer("key1", "node2")
        assert "node2" not in mesi.get_sharers("key1")