"""pytest suite for the Offline Field Service App PoC.

Run with::

    pytest test_field_service.py -v

Focused on CacheManager, OfflineSyncProcessor, and end-to-end coverage
across all 5 data structures (HashMap, Directed Graph, FIFO Queue,
Priority Heap, Trie) in 10 well-chosen tests.
"""

import pytest

from CacheManager import CacheManager
from OfflineSyncProcessor import OfflineSyncProcessor
from models import (
    TYPE_ACCOUNT,
    TYPE_WORK_ORDER,
    TYPE_WORK_ORDER_LINE_ITEM,
    TYPE_SERVICE_APPOINTMENT,
    make_account,
    make_work_order,
    make_work_order_line_item,
    make_service_appointment,
)


# ======================================================================
# Fixtures
# ======================================================================

@pytest.fixture
def cache() -> CacheManager:
    """CacheManager with small capacities so demotion/eviction is easy to trigger."""
    return CacheManager(l1_capacity=3, l2_capacity=5, l3_capacity=10)


@pytest.fixture
def processor() -> OfflineSyncProcessor:
    """A fresh OfflineSyncProcessor with no records cached."""
    return OfflineSyncProcessor()


@pytest.fixture
def seeded(processor: OfflineSyncProcessor) -> OfflineSyncProcessor:
    """Processor with one Account (ACC-001) already cached."""
    processor.cache_record(TYPE_ACCOUNT, make_account("ACC-001", "Acme Corp"))
    return processor


# ======================================================================
# CacheManager Tests (3 tests)
# ======================================================================

class TestCacheManager:
    """Core multi-tier cache: L1 → L2 → L3 with demotion, eviction, and promotion."""

    def test_put_get_and_tier(self, cache: CacheManager) -> None:
        """New records land in L1; get retrieves them; missing keys return None."""
        cache.put("K1", {"data": 1})
        assert cache.get("K1") == {"data": 1}
        assert cache.get_tier("K1") == "L1"
        assert cache.get("NOEXIST") is None
        assert cache.get_tier("NOPE") is None

    def test_demotion_and_eviction(self, cache: CacheManager) -> None:
        """L1 overflows → L2; L2 overflows → L3; L3 overflows → eviction."""
        # Fill L1 (3) + 1 more → oldest demoted to L2.
        for i in range(4):
            cache.put(f"K{i}", {"i": i})
        assert cache.get_tier("K0") == "L2"

        # Fill all tiers: L1(3) + L2(5) = 8; 9th pushes oldest to L3.
        for i in range(4, 9):
            cache.put(f"K{i}", {"i": i})
        assert cache.get_tier("K0") == "L3"

        # Total capacity = 3 + 5 + 10 = 18. 19th put evicts oldest from L3.
        for i in range(9, 19):
            cache.put(f"K{i}", {"i": i})
        assert cache.contains("K0") is False
        assert cache.contains("K18") is True
        assert cache.get_stats()["evictions"] >= 1

    def test_promotion_on_access(self, cache: CacheManager) -> None:
        """Accessing an item in L2 or L3 promotes it back to L1."""
        # --- L2 promotion ---
        # L1 cap=3, so 4th put demotes K0 to L2.
        for i in range(4):
            cache.put(f"K{i}", {"i": i})
        assert cache.get_tier("K0") == "L2"
        # Access promotes K0 back to L1.
        assert cache.get("K0") == {"i": 0}
        assert cache.get_tier("K0") == "L1"

        # --- L3 promotion (use fresh key prefix to avoid interference) ---
        # 9 puts fill L1(3)+L2(5)=8, so 9th demotes A0 all the way to L3.
        for i in range(9):
            cache.put(f"A{i}", {"i": i})
        assert cache.get_tier("A0") == "L3"
        # Access promotes A0 from L3 to L1.
        assert cache.get("A0") == {"i": 0}
        assert cache.get_tier("A0") == "L1"


# ======================================================================
# OfflineSyncProcessor Tests (6 tests) — one per data-structure area
# ======================================================================

class TestProcessorHashMap:
    """HashMap operations: cache, lookup, update, delete with dependency checks."""

    def test_cache_lookup_update_delete(self, processor: OfflineSyncProcessor) -> None:
        """CRUD cycle with id protection and dependent-aware deletion."""
        # Cache & lookup
        acc = make_account("ACC-001", "Acme Corp")
        assert processor.cache_record(TYPE_ACCOUNT, acc) is True
        record = processor.lookup_record(TYPE_ACCOUNT, "ACC-001")
        assert record is not None and record["name"] == "Acme Corp"
        assert processor.lookup_record(TYPE_ACCOUNT, "NO-SUCH") is None

        # Update — protects the id field
        assert processor.update_record(TYPE_ACCOUNT, "ACC-001", {"status": "Inactive"}) is True
        assert processor.lookup_record(TYPE_ACCOUNT, "ACC-001")["status"] == "Inactive"
        processor.update_record(TYPE_ACCOUNT, "ACC-001", {"id": "HACKED"})
        assert processor.lookup_record(TYPE_ACCOUNT, "ACC-001")["id"] == "ACC-001"

        # Delete refused when dependents exist
        processor.cache_record(
            TYPE_WORK_ORDER,
            make_work_order("WO-001", "Repair", account_id="ACC-001"),
        )
        assert processor.delete_record(TYPE_ACCOUNT, "ACC-001") is False

        # Delete succeeds after dependent is removed
        processor.delete_record(TYPE_WORK_ORDER, "WO-001")
        assert processor.delete_record(TYPE_ACCOUNT, "ACC-001") is True
        assert processor.lookup_record(TYPE_ACCOUNT, "ACC-001") is None

    def test_dependency_graph(self, processor: OfflineSyncProcessor) -> None:
        """Directed Graph: parent-child chain, orphan rejection, dependents."""
        # Orphan WorkOrder rejected
        assert processor.cache_record(
            TYPE_WORK_ORDER,
            make_work_order("WO-001", "Orphan", account_id="NO-ACC"),
        ) is False

        # Valid chain: Account → WorkOrder → WorkOrderLineItem → ServiceAppointment
        processor.cache_record(TYPE_ACCOUNT, make_account("A1", "Root"))
        processor.cache_record(
            TYPE_WORK_ORDER,
            make_work_order("W1", "Work", account_id="A1"),
        )
        processor.cache_record(
            TYPE_WORK_ORDER_LINE_ITEM,
            make_work_order_line_item("L1", "Line", work_order_id="W1"),
        )
        processor.cache_record(
            TYPE_SERVICE_APPOINTMENT,
            make_service_appointment("S1", "Appt", work_order_id="W1"),
        )

        # Dependency chains
        assert processor.get_dependency_chain("A1") == ["A1"]
        assert processor.get_dependency_chain("S1") == ["A1", "W1", "S1"]

        # Dependents
        deps = processor.get_dependents("A1")
        assert "W1" in deps and len(deps) == 1
        assert processor.has_dependents("A1") is True

    def test_fifo_sync_queue(self, processor: OfflineSyncProcessor) -> None:
        """FIFO Queue: insertion order preserved on dequeue; peek is non-destructive."""
        assert processor.dequeue_standard_sync() is None
        assert processor.peek_standard_sync() is None

        processor.enqueue_standard_sync("update", "A", {"v": 1})
        processor.enqueue_standard_sync("update", "B", {"v": 2})
        processor.enqueue_standard_sync("update", "C", {"v": 3})
        assert processor.standard_queue_size() == 3

        # Peek
        peeked = processor.peek_standard_sync()
        assert peeked is not None and peeked[2] == "A"
        assert processor.standard_queue_size() == 3  # unchanged

        # Dequeue — FIFO order
        first = processor.dequeue_standard_sync()
        assert first is not None and first[2] == "A"
        second = processor.dequeue_standard_sync()
        assert second is not None and second[2] == "B"

    def test_priority_sync_queue(self, processor: OfflineSyncProcessor) -> None:
        """Priority Heap: lower severity number = higher priority, dequeued first."""
        assert processor.dequeue_priority_sync() is None
        assert processor.peek_priority_sync() is None

        processor.enqueue_priority_sync(3, "update", "low", {})
        processor.enqueue_priority_sync(1, "update", "critical", {})
        processor.enqueue_priority_sync(2, "update", "medium", {})
        assert processor.priority_queue_size() == 3

        # Peek
        peeked = processor.peek_priority_sync()
        assert peeked is not None and peeked[3] == "critical"
        assert processor.priority_queue_size() == 3  # unchanged

        # Dequeue — priority order (severity 1 before 2 before 3)
        first = processor.dequeue_priority_sync()
        assert first is not None and first[3] == "critical"
        second = processor.dequeue_priority_sync()
        assert second is not None and second[3] == "medium"

    def test_sync_processing(self, processor: OfflineSyncProcessor) -> None:
        """Sync drain: priority queue emptied before FIFO; max_items respected."""
        # Empty queue
        assert processor.process_sync_queue() == []

        # Priority before FIFO
        processor.enqueue_standard_sync("update", "standard", {"x": 1})
        processor.enqueue_priority_sync(1, "update", "urgent", {"y": 2})
        results = processor.process_sync_queue(max_items=10)
        types = [r["type"] for r in results]
        assert types[0] == "priority"
        assert types[1] == "standard"
        assert processor.priority_queue_size() == 0
        assert processor.standard_queue_size() == 0

        # max_items limit on FIFO
        for i in range(5):
            processor.enqueue_standard_sync("update", str(i), {})
        results = processor.process_sync_queue(max_items=2)
        assert len([r for r in results if r["type"] == "standard"]) == 2
        assert processor.standard_queue_size() == 3

    def test_trie_prefix_search(self, seeded: OfflineSyncProcessor) -> None:
        """Trie-based prefix search with case-insensitive matching."""
        # Match
        assert "Account:ACC-001" in seeded.search_by_prefix("acm")
        # Case insensitive
        assert "Account:ACC-001" in seeded.search_by_prefix("ACM")
        # No match
        assert seeded.search_by_prefix("xyz") == []
        # Uninitialized trie (no records cached)
        p = OfflineSyncProcessor()
        assert p.search_by_prefix("a") == []


# ======================================================================
# End-to-End Test (1 test)
# ======================================================================

class TestEndToEnd:
    """Single end-to-end test exercising all 5 data structures in one flow."""

    def test_all_five_data_structures_together(
        self, processor: OfflineSyncProcessor
    ) -> None:
        """HashMap → Graph → FIFO → Priority Heap → Trie, then drain sync."""
        # HashMap — cache records
        processor.cache_record(TYPE_ACCOUNT, make_account("ACC", "Acme"))
        processor.cache_record(
            TYPE_WORK_ORDER,
            make_work_order("WO", "Repair Generator", account_id="ACC"),
        )

        # Directed Graph — dependency chain
        assert processor.has_dependents("ACC") is True
        assert processor.get_dependency_chain("WO") == ["ACC", "WO"]

        # FIFO Queue — standard sync
        processor.enqueue_standard_sync("update", "WO", {"status": "Done"})
        assert processor.standard_queue_size() == 1

        # Priority Heap — urgent sync
        processor.enqueue_priority_sync(1, "update", "WO", {"safety": True})
        assert processor.priority_queue_size() == 1

        # Trie — prefix search
        results = processor.search_by_prefix("repair")
        assert "WorkOrder:WO" in results

        # Drain sync — priority first, then standard
        results = processor.process_sync_queue()
        assert len(results) == 2
        assert results[0]["type"] == "priority"
        assert results[1]["type"] == "standard"
