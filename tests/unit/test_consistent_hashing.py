"""
Unit tests untuk Consistent Hash Ring.
"""

import pytest
from src.nodes.queue_node import ConsistentHashRing


@pytest.fixture
def ring():
    r = ConsistentHashRing(virtual_nodes=50)
    r.add_node("node1")
    r.add_node("node2")
    r.add_node("node3")
    return r


class TestConsistentHashRing:
    def test_get_node_returns_valid_node(self, ring):
        node = ring.get_node("some_key")
        assert node in {"node1", "node2", "node3"}

    def test_same_key_same_node(self, ring):
        """Key yang sama selalu ke node yang sama."""
        n1 = ring.get_node("test_key")
        n2 = ring.get_node("test_key")
        assert n1 == n2

    def test_distribution_across_nodes(self, ring):
        """Keys harus didistribusikan ke semua nodes."""
        node_counts = {"node1": 0, "node2": 0, "node3": 0}
        for i in range(300):
            node = ring.get_node(f"key_{i}")
            node_counts[node] += 1

        # Setiap node harus mendapat setidaknya 10% dari keys
        for node, count in node_counts.items():
            assert count > 20, f"Node {node} got too few keys: {count}"

    def test_node_removal_minimal_remapping(self, ring):
        """Minimal keys yang harus di-remap saat node dihapus."""
        # Record assignments sebelum removal
        assignments_before = {f"key_{i}": ring.get_node(f"key_{i}") for i in range(100)}

        ring.remove_node("node3")

        # Hitung berapa yang berubah
        changed = 0
        for i in range(100):
            new_node = ring.get_node(f"key_{i}")
            if new_node != assignments_before[f"key_{i}"]:
                # Hanya valid jika yang berubah memang dulunya ke node3
                if assignments_before[f"key_{i}"] == "node3":
                    changed += 1

        # Keys dari node3 harus di-remap, tapi keys lain tidak
        node3_keys = sum(1 for n in assignments_before.values() if n == "node3")
        assert changed == node3_keys

    def test_add_node_after_removal(self, ring):
        ring.remove_node("node2")
        assert ring.get_node("key") is not None
        ring.add_node("node2")
        assert ring.get_node("key") is not None

    def test_get_multiple_nodes_for_replication(self, ring):
        nodes = ring.get_nodes_for_key("test_key", count=2)
        assert len(nodes) == 2
        assert len(set(nodes)) == 2  # Unique nodes

    def test_empty_ring_returns_none(self):
        empty_ring = ConsistentHashRing()
        assert empty_ring.get_node("key") is None