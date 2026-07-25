"""Offline Field Service App --- Client calling Code Mock Demo.

Run with::

    python demo.py

Walks through 8 scenarios demonstrating all 5 core data structures:

1. HashMap        --- Record caching & O(1) lookups
2. Directed Graph --- Dependency validation & chain traversal
3. FIFO Queue     --- Ordered offline edit queuing
4. Binary Heap    --- Priority-based urgent transactions
5. Trie           --- Predictive prefix search

Plus multi-tier cache (L1/L2/L3) architecture and comprehensive statistics.
"""

import sys

from OfflineSyncProcessor import OfflineSyncProcessor
from models import (
    TYPE_ACCOUNT,
    TYPE_SERVICE_APPOINTMENT,
    TYPE_WORK_ORDER,
    TYPE_WORK_ORDER_LINE_ITEM,
    make_account,
    make_service_appointment,
    make_work_order,
    make_work_order_line_item,
)


# ---------------------------------------------------------------------------
# Pretty-print helpers
# ---------------------------------------------------------------------------

SEP = "=" * 64
SUB = "-" * 48


def header(title: str) -> None:
    print(f"\n\n{SEP}")
    print(f"  {title}")
    print(SEP)


def sub(text: str) -> None:
    print(f"\n{SUB}")
    print(f"  {text}")
    print(SUB)


def step(msg: str) -> None:
    print(f"\n  >>> {msg}")


def ok(msg: str = "OK") -> None:
    print(f"      [OK]  {msg}")


def fail(msg: str) -> None:
    print(f"      [FAIL]  {msg}")


def info(key: str, value: object) -> None:
    print(f"      {key}: {value}")


def bullet(text: str) -> None:
    print(f"    • {text}")


# ---------------------------------------------------------------------------
# Main demo
# ---------------------------------------------------------------------------


def main() -> None:
    osp = OfflineSyncProcessor()

    # ==================================================================
    # Scenario 1: Seeding Enterprise Data
    # ==================================================================
    header("Scenario 1: Seeding Enterprise Data  [HashMap + Directed Graph]")

    step("Creating Account ACC-001 (Acme Corp) ...")
    acc1 = make_account("ACC-001", "Acme Corp", industry="Manufacturing")
    if osp.cache_record(TYPE_ACCOUNT, acc1):
        ok("Cached Account:ACC-001")
    else:
        fail("Could not cache Account:ACC-001")

    step("Creating Account ACC-002 (Beta Industries) ...")
    acc2 = make_account("ACC-002", "Beta Industries", industry="Energy")
    if osp.cache_record(TYPE_ACCOUNT, acc2):
        ok("Cached Account:ACC-002")
    else:
        fail("Could not cache Account:ACC-002")

    step("Creating WorkOrder WO-001 (Repair Generator) under ACC-001 ...")
    wo1 = make_work_order(
        "WO-001", "Repair Generator",
        account_id="ACC-001",
        priority="High",
        description="Emergency generator repair at main plant",
    )
    if osp.cache_record(TYPE_WORK_ORDER, wo1):
        ok("Cached WorkOrder:WO-001")
    else:
        fail("Could not cache WorkOrder:WO-001")

    step("Creating WorkOrder WO-002 (Annual Maintenance) under ACC-001 ...")
    wo2 = make_work_order(
        "WO-002", "Annual Maintenance",
        account_id="ACC-001",
        priority="Medium",
    )
    if osp.cache_record(TYPE_WORK_ORDER, wo2):
        ok("Cached WorkOrder:WO-002")
    else:
        fail("Could not cache WorkOrder:WO-002")

    step("Creating WorkOrderLineItems under WO-001 ...")
    line_items = [
        ("WLI-001", "Replace Oil Filter"),
        ("WLI-002", "Inspect Bearings"),
        ("WLI-003", "Calibrate Sensors"),
    ]
    for wli_id, wli_name in line_items:
        wli = make_work_order_line_item(wli_id, wli_name, work_order_id="WO-001")
        if osp.cache_record(TYPE_WORK_ORDER_LINE_ITEM, wli):
            ok(f"Cached {wli_id} - {wli_name}")
        else:
            fail(f"Could not cache {wli_id}")

    step("Creating ServiceAppointment SA-001 under WO-001 ...")
    sa = make_service_appointment(
        "SA-001", "Generator Repair Visit",
        work_order_id="WO-001",
        technician_id="TECH-42",
    )
    if osp.cache_record(TYPE_SERVICE_APPOINTMENT, sa):
        ok("Cached ServiceAppointment:SA-001")
    else:
        fail("Could not cache ServiceAppointment:SA-001")

    stats = osp.get_cache_stats()
    info("Total records cached", stats["total_records"])
    info("By type", stats["records_by_type"])

    # ==================================================================
    # Scenario 2: Offline Predictive Search  (Trie)
    # ==================================================================
    header("Scenario 2: Offline Predictive Search / Autocomplete  [Trie]")

    test_prefixes = ["rep", "gen", "acm", "bet", "cal", "ann", "xyz"]
    for prefix in test_prefixes:
        results = osp.search_by_prefix(prefix)
        if results:
            ok(f"Prefix '{prefix}' -> {len(results)} result(s): {results}")
        else:
            info(f"Prefix '{prefix}'", "(no matches)")

    # ==================================================================
    # Scenario 3: Offline Edits & Standard Sync Queue  (FIFO)
    # ==================================================================
    header("Scenario 3: Offline Edits & Standard Sync Queue  [FIFO Queue]")

    step("Technician updates WO-001 status to 'In Progress' ...")
    if osp.update_record(TYPE_WORK_ORDER, "WO-001", {"status": "In Progress"}):
        updated = osp.lookup_record(TYPE_WORK_ORDER, "WO-001")
        info("WO-001 new status", updated["status"] if updated else "???")
    else:
        fail("Update failed")

    step("Queueing standard sync for WO-001 ...")
    osp.enqueue_standard_sync("update", "WO-001", {"status": "In Progress"})
    ok("Queued")

    step("Technician updates WLI-001 quantity to 2 ...")
    osp.update_record(TYPE_WORK_ORDER_LINE_ITEM, "WLI-001", {"quantity": 2})
    osp.enqueue_standard_sync("update", "WLI-001", {"quantity": 2})
    ok("Queued")

    step("Technician updates ACC-002 status to 'Inactive' ...")
    osp.update_record(TYPE_ACCOUNT, "ACC-002", {"status": "Inactive"})
    osp.enqueue_standard_sync("update", "ACC-002", {"status": "Inactive"})
    ok("Queued")

    info("Standard queue pending", osp.standard_queue_size())
    info("Total pending sync", osp.get_pending_sync_count())

    # ==================================================================
    # Scenario 4: Priority Queue  (Binary Heap)
    # ==================================================================
    header("Scenario 4: Priority Queue for Urgent Transactions  [Binary Heap]")

    step("SAFETY ISSUE!  Queueing priority sync at severity=1 ...")
    osp.enqueue_priority_sync(
        1, "update", "WO-001",
        {"safety_flag": True, "requires_immediate_attention": True},
    )
    ok("Priority sync queued at severity=1 (critical)")

    step("COMPLIANCE UPDATE! Queueing at severity=3 ...")
    osp.enqueue_priority_sync(
        3, "update", "ACC-001",
        {"compliance_update": True},
    )
    ok("Priority sync queued at severity=3 (compliance)")

    info("Standard queue", osp.standard_queue_size())
    info("Priority queue", osp.priority_queue_size())
    info("Total pending", osp.get_pending_sync_count())

    # ==================================================================
    # Scenario 5: Dependency Validation  (Directed Graph)
    # ==================================================================
    header("Scenario 5: Dependency Graph Validation  [Directed Graph]")

    step("Attempting to cache WLI-999 with non-existent parent WorkOrder ...")
    orphan = make_work_order_line_item(
        "WLI-999", "Orphan Part", work_order_id="NONEXISTENT"
    )
    if osp.cache_record(TYPE_WORK_ORDER_LINE_ITEM, orphan):
        fail("Accepted orphan --- BUG!")
    else:
        ok("Rejected orphan --- correct! Parent not found in cache.")

    step("Attempting to delete ACC-001 which has 2 dependent WorkOrders ...")
    dependents = osp.get_dependents("ACC-001")
    info("Dependents of ACC-001", dependents)

    if osp.delete_record(TYPE_ACCOUNT, "ACC-001"):
        fail("Deleted parent with dependents --- BUG!")
    else:
        ok("Deletion refused --- correct! Must delete children first.")

    step("Dependency chain for WLI-003 ...")
    chain = osp.get_dependency_chain("WLI-003")
    info("Chain", " -> ".join(chain))

    step("Dependency chain for SA-001 ...")
    chain = osp.get_dependency_chain("SA-001")
    info("Chain", " -> ".join(chain))

    # ==================================================================
    # Scenario 6: Process Sync Queue
    # ==================================================================
    header("Scenario 6: Processing Sync Queue  [Priority + FIFO]")

    info("Pending before processing", osp.get_pending_sync_count())

    step("Draining sync queue (priority first, then FIFO) ...")
    results = osp.process_sync_queue(max_items=10)

    for r in results:
        tag = "[PRIORITY]" if r["type"] == "priority" else "[STANDARD]"
        print(
            f"      {tag}  {r['record_id']:8s}"
            f"  action={r['action']:6s}"
            f"  severity={r.get('severity', 'N/A')}"
            f"  -> {r['status']}"
        )

    info("Processed", f"{len(results)} transactions")
    info("Remaining pending", osp.get_pending_sync_count())

    # ==================================================================
    # Scenario 7: Multi-Tier Cache Architecture
    # ==================================================================
    header("Scenario 7: Multi-Tier Cache Architecture  [L1 / L2 / L3]")

    step("Simulating access patterns to trigger tier promotion / demotion ...")

    # Repeatedly access a few "hot" records.
    for _ in range(5):
        osp.lookup_record(TYPE_WORK_ORDER, "WO-001")
        osp.lookup_record(TYPE_ACCOUNT, "ACC-001")

    # Access a record that may have been demoted.
    osp.lookup_record(TYPE_WORK_ORDER_LINE_ITEM, "WLI-003")

    cm_stats = osp.cache_manager.get_stats()
    info("L1 size (hot)", cm_stats["l1_size"])
    info("L2 size (warm)", cm_stats["l2_size"])
    info("L3 size (cold)", cm_stats["l3_size"])
    info("Total cached", cm_stats["total_cached"])

    bullet(
        "Hits: "
        f"L1={cm_stats['hits_l1']}, "
        f"L2={cm_stats['hits_l2']}, "
        f"L3={cm_stats['hits_l3']}, "
        f"Misses={cm_stats['misses']}"
    )
    info("Hit rate", f"{cm_stats['hit_rate']:.2%}")
    info("Evictions", cm_stats["evictions"])

    # ==================================================================
    # Scenario 8: Complete Statistics
    # ==================================================================
    header("Scenario 8: Complete Cache Statistics  [All 5 Data Structures]")

    stats = osp.get_cache_stats()

    bullet(f"Total records in cache: {stats['total_records']}")
    bullet("Records by type:")
    for obj_type, count in stats["records_by_type"].items():
        print(f"          {obj_type}: {count}")

    bullet(f"Standard sync queue: {stats['standard_queue_size']} pending")
    bullet(f"Priority sync heap:  {stats['priority_queue_size']} pending")
    bullet(f"Dependency edges:   {stats['dependency_edges']}")
    bullet(f"Trie initialized:   {stats['trie_initialized']}")

    cm = stats["cache_manager"]
    bullet("Cache tiers:")
    print(f"          L1: {cm['l1_size']}/{cm['l1_capacity']}")
    print(f"          L2: {cm['l2_size']}/{cm['l2_capacity']}")
    print(f"          L3: {cm['l3_size']}/{cm['l3_capacity']}")

    bullet("Cache performance:")
    print(f"          Hit rate:  {cm['hit_rate']:.2%}")
    print(f"          Evictions: {cm['evictions']}")

    # ==================================================================
    # Done
    # ==================================================================
    header("Demo Complete")
    bullet("All 5 data structures exercised successfully:")
    for ds in [
        "HashMap (dict)                          -- record_cache",
        "Directed Graph (adjacency list)         -- dependency_graph",
        "FIFO Queue (collections.deque)          -- standard_sync_queue",
        "Binary Heap (heapq)                     -- priority_sync_heap",
        "Trie / Prefix Tree (TrieNode)           -- search_trie",
    ]:
        print(f"        {ds}")
    bullet("Multi-tier cache (L1/L2/L3) exercised via CacheManager")
    print()


if __name__ == "__main__":
    main()
