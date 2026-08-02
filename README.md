# Offline Field Service App

A offline sync engine for field service mobile apps. Think of a technician repairing equipment in a concrete basement with zero cell reception — this is the little engine that lets their app keep working anyway. It caches records locally, lets you search and edit them offline, then syncs everything back when you're online again.

## How It Works

There are five data structures doing the heavy lifting, all living inside `OfflineSyncProcessor`:

| What                  | Data Structure                      | Why                                                                               |
| --------------------- | ----------------------------------- | --------------------------------------------------------------------------------- |
| Record store          | **HashMap** (dict)                  | O(1) lookups — instant, even with thousands of records                            |
| Parent-child tracking | **Directed Graph** (adjacency list) | Prevents orphans, blocks deletion of records that still have children             |
| Regular sync queue    | **FIFO Queue** (deque)              | Edits sync in the exact order the tech made them                                  |
| Urgent sync queue     | **Binary Heap** (heapq)             | Safety-critical changes jump the line — severity 1 always syncs before severity 5 |
| Offline search        | **Trie** (prefix tree)              | Type "rep" and instantly see "Repair Generator" — no network needed               |

On top of that, `CacheManager` adds a three-tier LRU cache (L1 → L2 → L3). Hot records stay in L1, cold ones trickle down to L3, and the least-used eventually get evicted. It's all in-memory right now, but L3 is designed to be swappable with SQLite later.

**The data model** is four record types in a natural hierarchy:

```
Account → WorkOrder → WorkOrderLineItem
                    → ServiceAppointment
```

Each record is just a plain dict (built by factory functions in `models.py`), because in the real world this data comes from a REST API as JSON.

**The sync rule:** when connectivity comes back, _all_ priority heap entries drain before _any_ standard FIFO entries. A safety flag on a work order is more important than 500 routine status updates queued ahead of it.

## Files

| File                      | What's in it                                                    |
| ------------------------- | --------------------------------------------------------------- |
| `models.py`               | Record factories and validation                                 |
| `TrieNode.py`             | Prefix tree for search/autocomplete (with pruning on delete)    |
| `CacheManager.py`         | Three-tier LRU cache with O(1) eviction via OrderedDict         |
| `OfflineSyncProcessor.py` | Main orchestrator with reverse-index and per-type index lookups |
| `demo.py`                 | Runnable demo walking through 8 scenarios                       |
| `test_field_service.py`   | 10 pytest tests covering all five data structures               |
| `benchmark.py`            | Performance harness — compares optimized vs baseline at scale   |
| `baseline/`               | Frozen pre-optimization code from git HEAD                      |

## Running It

```bash
# Run the demo (walks through all 8 scenarios)
python demo.py

# Run all tests
pytest test_field_service.py -v

# Quick benchmark (1K records, single run)
python benchmark.py --quick

# Full benchmark (1K and 10K records, median of 3 runs)
python benchmark.py --scales 1000,10000 --runs 3

# Compare against the unoptimized baseline
python benchmark.py --scales 1000,10000 --runs 3 --variant baseline
```

## Performance (10,000 records)

Here's how the optimized version stacks up against the Phase 2 baseline. Each number is the median of 3 runs on the same machine.

| Operation               | Baseline      | Optimized      | Improvement |
| ----------------------- | ------------- | -------------- | ----------- |
| Cache a record          | 7,405 ops/s   | 88,061 ops/s   | **12×**     |
| Lookup by ID            | 6,748 ops/s   | 191,622 ops/s  | **28×**     |
| Get all records by type | 2.94 ms       | 0.23 ms        | **13×**     |
| Walk dependency chain   | 190.0 µs      | 3.8 µs         | **50×**     |
| Trie prefix search      | 52.8 µs       | 38.0 µs        | 1.4×        |
| Cache put (with tiers)  | 25,144 ops/s  | 861,485 ops/s  | **34×**     |
| FIFO enqueue/dequeue    | 2.2M ops/s    | 2.5M ops/s     | 1.1×        |
| Priority heap push/pop  | 736K ops/s    | 676K ops/s     | 0.9×        |

Three bottlenecks drove the biggest gains: an O(n) full-scan in the dependency chain lookup (fixed with a reverse index), an O(n) timestamp scan on every cache eviction (replaced with O(1) OrderedDict), and an O(n) prefix scan for type-filtered queries (fixed with a per-type index). The trie also got node pruning so delete doesn't leave dead nodes piling up over time. FIFO and heap numbers barely moved because they were already as fast as they get.
