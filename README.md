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

| File                      | What's in it                                               |
| ------------------------- | ---------------------------------------------------------- |
| `models.py`               | Record factories and validation                            |
| `TrieNode.py`             | Prefix tree for search/autocomplete                        |
| `CacheManager.py`         | Three-tier LRU cache (L1/L2/L3)                            |
| `OfflineSyncProcessor.py` | The main orchestrator — all five data structures live here |
| `demo.py`                 | Runnable demo walking through 8 scenarios                  |
| `test_field_service.py`   | pytest tests (~84 tests across all components)             |

## Running It

```bash
# Run the demo (walks through all 8 scenarios with formatted output)
python demo.py

# Run all tests
pytest test_field_service.py -v

```
