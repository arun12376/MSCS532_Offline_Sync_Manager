"""Core orchestrator for the Offline Field Service App.

Manages five distinct data structures that together provide offline
record caching, dependency integrity, ordered sync queuing, priority-based
urgent transactions, and predictive prefix search.

Usage::

    from OfflineSyncProcessor import OfflineSyncProcessor
    from models import make_account, make_work_order

    osp = OfflineSyncProcessor()
    osp.cache_record("Account", make_account("ACC-001", "Acme Corp"))
    osp.cache_record("WorkOrder", make_work_order("WO-001", "Repair",
                                                   account_id="ACC-001"))
    osp.search_by_prefix("acm")   # -> ["Account:ACC-001"]
"""

import heapq
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from CacheManager import CacheManager
from models import (
    ALL_TYPES,
    FOREIGN_KEY_MAP,
    TYPE_ACCOUNT,
    TYPE_SERVICE_APPOINTMENT,
    TYPE_WORK_ORDER,
    TYPE_WORK_ORDER_LINE_ITEM,
)
from TrieNode import TrieNode


class OfflineSyncProcessor:

    # ------------------------------------------------------------------
    # Configuration constants
    # ------------------------------------------------------------------

    #: Static type-hierarchy definition.
    #: Keys are object types; values are the parent types they depend on.
    TYPE_HIERARCHY: Dict[str, List[str]] = {
        TYPE_ACCOUNT: [],
        TYPE_WORK_ORDER: [TYPE_ACCOUNT],
        TYPE_WORK_ORDER_LINE_ITEM: [TYPE_WORK_ORDER],
        TYPE_SERVICE_APPOINTMENT: [TYPE_WORK_ORDER],
    }

    #: Maximum records per object type (per-type limit to prevent skew).
    MAX_PER_TYPE: int = 10000

    #: Maximum depth of the dependency hierarchy.
    MAX_HIERARCHY_DEPTH: int = 9

    #: Absolute ceiling on total cached records across all types.
    TOTAL_CACHE_CAP: int = 1000000

    # ------------------------------------------------------------------
    # Constructor
    # ------------------------------------------------------------------

    def __init__(self) -> None:
        # ---- Data Structure #1: HASH MAP (record cache) ----
        # Key format: ``"{obj_type}:{record_id}"``
        self.record_cache: Dict[str, Dict[str, Any]] = {}

        # ---- Data Structure #2: DIRECTED GRAPH (adjacency list) ----
        # Maps *parent* record_id -> [*child* record_id, ...]
        self.dependency_graph: Dict[str, List[str]] = {}

        # ---- Data Structure #3: FIFO QUEUE ----
        # Each entry: (sequence_number, action, record_id, data)
        self.standard_sync_queue: deque = deque()

        # ---- Data Structure #4: BINARY HEAP (min-heap) ----
        # Each entry: (severity, timestamp, action, record_id, data)
        # Lower *severity* value = higher priority.
        self.priority_sync_heap: List[Tuple[int, float, str, str, Dict[str, Any]]] = []

        # ---- Data Structure #5: TRIE (lazy-initialized) ----
        self.search_trie: Optional[TrieNode] = None

        # ---- Multi-tier cache manager ----
        self.cache_manager: CacheManager = CacheManager()

        # ---- Counters ----
        self._record_count_by_type: Dict[str, int] = {t: 0 for t in ALL_TYPES}
        self._total_records: int = 0
        self._sync_sequence: int = 0  # monotonic counter for FIFO ordering

    # ==================================================================
    # HASH MAP OPERATIONS  (Data Structure #1)
    # ==================================================================

    def cache_record(
        self, obj_type: str, record: Dict[str, Any]
    ) -> bool:
        """Cache a single record for offline access.

        Validation steps (in order):

        1. Reject unknown object types.
        2. Check per-type capacity (``MAX_PER_TYPE``).
        3. Check total cache cap (``TOTAL_CACHE_CAP``).
        4. Check hierarchy depth (``MAX_HIERARCHY_DEPTH``).
        5. Validate that required parent records exist in cache.
        6. Store in ``record_cache`` HashMap.
        7. Register dependency edges in ``dependency_graph``.
        8. Index the record name in the Trie.
        9. Store in ``cache_manager`` (L1 tier).

        Returns:
            True on success, False if any validation step fails.
        """
        record_id = record.get("id", "")
        if not record_id:
            return False

        # 1. Type guard
        if obj_type not in self.TYPE_HIERARCHY:
            return False

        # 2. Per-type capacity
        if self._record_count_by_type.get(obj_type, 0) >= self.MAX_PER_TYPE:
            return False

        # 3. Total capacity
        if self._total_records >= self.TOTAL_CACHE_CAP:
            return False

        # 4. Hierarchy depth
        if not self._validate_hierarchy_depth(obj_type):
            return False

        # 5. Parent dependency validation
        valid, _ = self._validate_dependency(obj_type, record)
        if not valid:
            return False

        cache_key = f"{obj_type}:{record_id}"

        # Detect duplicate: if already cached, update instead of
        # double-counting.
        is_update = cache_key in self.record_cache

        # 6. Store in HashMap
        self.record_cache[cache_key] = record

        # 7. Register dependency edges (skip on update --- edges already exist).
        if not is_update:
            self._register_dependencies(obj_type, record)

        # 8. Index in Trie
        name = record.get("name", "")
        if name:
            self.index_for_search(cache_key, name)

        # 9. Store in multi-tier cache
        self.cache_manager.put(cache_key, record)

        # Update counters (only on first insert).
        if not is_update:
            self._record_count_by_type[obj_type] = (
                self._record_count_by_type.get(obj_type, 0) + 1
            )
            self._total_records += 1

        return True

    def lookup_record(
        self, obj_type: str, record_id: str
    ) -> Optional[Dict[str, Any]]:
        """Retrieve a cached record by type and ID.

        Checks the HashMap first for O(1) access, then also hits the
        CacheManager so tiering statistics stay accurate.

        Returns:
            The record dict, or None if not found.
        """
        cache_key = f"{obj_type}:{record_id}"
        if cache_key not in self.record_cache:
            return None
        # Touch the tiered cache so access stats are updated.
        self.cache_manager.get(cache_key)
        return self.record_cache[cache_key]

    def update_record(
        self,
        obj_type: str,
        record_id: str,
        updates: Dict[str, Any],
    ) -> bool:
        """Update fields on an existing cached record (shallow merge).

        The 'id', 'type', and foreign-key fields are NOT updated even if
        present in *updates* --- they are structural and must not change
        after initial caching.

        Returns:
            True on success, False if the record does not exist.
        """
        cache_key = f"{obj_type}:{record_id}"
        if cache_key not in self.record_cache:
            return False

        # Protect structural fields.
        protected = {"id", "type"}
        protected.add(FOREIGN_KEY_MAP.get(obj_type, ""))
        safe_updates = {k: v for k, v in updates.items() if k not in protected}

        self.record_cache[cache_key].update(safe_updates)

        # Keep the tiered cache in sync.
        self.cache_manager.put(cache_key, self.record_cache[cache_key])

        return True

    def delete_record(self, obj_type: str, record_id: str) -> bool:
        """Delete a cached record.

        Refuses to delete if the record has dependent children (referential
        integrity).  Removes the record from the HashMap, dependency graph,
        Trie, and CacheManager.

        Returns:
            True on success, False if not found or has dependents.
        """
        cache_key = f"{obj_type}:{record_id}"
        if cache_key not in self.record_cache:
            return False
        if self.has_dependents(record_id):
            return False

        record = self.record_cache.pop(cache_key)

        # Clean up dependency graph entries where this record is a child.
        self._unregister_dependencies(obj_type, record)

        # Clean up the dependency graph for this record as a parent.
        self.dependency_graph.pop(record_id, None)

        # Remove from Trie.
        name = record.get("name", "")
        if name and self.search_trie is not None:
            self.remove_from_search_index(cache_key, name)

        # Remove from tiered cache.
        self.cache_manager.remove(cache_key)

        # Update counters.
        self._record_count_by_type[obj_type] = max(
            0, self._record_count_by_type.get(obj_type, 1) - 1
        )
        self._total_records = max(0, self._total_records - 1)

        return True

    def get_all_records_of_type(self, obj_type: str) -> List[Dict[str, Any]]:
        """Return all cached records of the given type."""
        prefix = f"{obj_type}:"
        return [
            record
            for key, record in self.record_cache.items()
            if key.startswith(prefix)
        ]

    # ==================================================================
    # DIRECTED GRAPH OPERATIONS  (Data Structure #2)
    # ==================================================================

    def add_dependency(self, parent_id: str, child_id: str) -> None:
        """Register *child_id* as dependent on *parent_id*."""
        if parent_id not in self.dependency_graph:
            self.dependency_graph[parent_id] = []
        if child_id not in self.dependency_graph[parent_id]:
            self.dependency_graph[parent_id].append(child_id)

    def remove_dependency(self, parent_id: str, child_id: str) -> bool:
        """Remove a single dependency edge.

        Returns:
            True if the edge existed, False otherwise.
        """
        children = self.dependency_graph.get(parent_id)
        if not children:
            return False
        try:
            children.remove(child_id)
            if not children:
                del self.dependency_graph[parent_id]
            return True
        except ValueError:
            return False

    def get_dependents(self, record_id: str) -> List[str]:
        """Return all records that depend directly on *record_id*."""
        return list(self.dependency_graph.get(record_id, []))

    def has_dependents(self, record_id: str) -> bool:
        """Check whether any records depend on *record_id*."""
        return record_id in self.dependency_graph and bool(
            self.dependency_graph[record_id]
        )

    def get_dependency_chain(self, record_id: str) -> List[str]:
        """Walk from root ancestor down to *record_id*.

        Uses the parent-reference fields in each cached record to climb
        upward, then reverses the result so the chain reads root-first.

        Returns:
            A list of record IDs from the topmost ancestor to *record_id*
            itself.  May be just ``[record_id]`` for root types.
        """
        chain: List[str] = []

        # Find the record in cache (search by trailing record_id).
        record = self._find_record(record_id)
        if record is None:
            return [record_id]

        # Walk up through parent references.
        self._walk_ancestors(record, chain)

        # chain now holds [record_id, parent_id, grandparent_id, ...].
        chain.reverse()
        return chain

    def _walk_ancestors(
        self, record: Dict[str, Any], chain: List[str]
    ) -> None:
        """Recursively walk parent references upward, appending IDs to *chain*."""
        record_id = record.get("id", "")
        chain.append(record_id)

        obj_type = record.get("type", "")
        fk_field = FOREIGN_KEY_MAP.get(obj_type)
        if not fk_field:
            return  # root type --- no parent

        parent_id = record.get(fk_field)
        if not parent_id:
            return

        parent = self._find_record(parent_id)
        if parent is not None:
            self._walk_ancestors(parent, chain)

    def _find_record(self, record_id: str) -> Optional[Dict[str, Any]]:
        """Find a record in cache by its bare record_id (without type prefix)."""
        for key, value in self.record_cache.items():
            if key.endswith(f":{record_id}"):
                return value
        return None

    def _validate_dependency(
        self, obj_type: str, record: Dict[str, Any]
    ) -> Tuple[bool, str]:
        """Verify that all required parent records exist in cache.

        Returns:
            ``(True, "")`` on success, ``(False, error_message)`` on failure.
        """
        parent_types = self.TYPE_HIERARCHY.get(obj_type, [])
        for parent_type in parent_types:
            fk_field = FOREIGN_KEY_MAP.get(obj_type, "")
            parent_id = record.get(fk_field)
            if not parent_id:
                return (
                    False,
                    f"{obj_type} is missing required field '{fk_field}'.",
                )
            parent_key = f"{parent_type}:{parent_id}"
            if parent_key not in self.record_cache:
                return (
                    False,
                    f"Parent {parent_type}:{parent_id} not found in cache. "
                    f"Cache the parent before caching this {obj_type}.",
                )
        return (True, "")

    def _validate_hierarchy_depth(self, obj_type: str) -> bool:
        """Return True if *obj_type* does not exceed MAX_HIERARCHY_DEPTH.

        Depth is calculated as the number of ancestor levels in
        ``TYPE_HIERARCHY``.
        """
        depth = 0
        current = obj_type
        visited: set = set()

        while current in self.TYPE_HIERARCHY:
            if current in visited:
                break  # cycle guard
            visited.add(current)
            parents = self.TYPE_HIERARCHY[current]
            if not parents:
                break
            depth += 1
            current = parents[0]  # walk up the first parent
            if depth > self.MAX_HIERARCHY_DEPTH:
                return False

        return depth <= self.MAX_HIERARCHY_DEPTH

    def _register_dependencies(
        self, obj_type: str, record: Dict[str, Any]
    ) -> None:
        """Add parent->child edges for a newly cached record."""
        child_id = record.get("id", "")
        fk_field = FOREIGN_KEY_MAP.get(obj_type)
        if fk_field:
            parent_id = record.get(fk_field)
            if parent_id:
                self.add_dependency(parent_id, child_id)

    def _unregister_dependencies(
        self, obj_type: str, record: Dict[str, Any]
    ) -> None:
        """Remove parent->child edges when a record is deleted."""
        child_id = record.get("id", "")
        fk_field = FOREIGN_KEY_MAP.get(obj_type)
        if fk_field:
            parent_id = record.get(fk_field)
            if parent_id:
                self.remove_dependency(parent_id, child_id)

    # ==================================================================
    # FIFO QUEUE OPERATIONS  (Data Structure #3)
    # ==================================================================

    def enqueue_standard_sync(
        self, action: str, record_id: str, data: Dict[str, Any]
    ) -> None:
        """Add a transaction to the standard FIFO sync queue.

        Args:
            action: e.g. ``"create"``, ``"update"``, ``"delete"``.
            record_id: The bare record ID (without type prefix).
            data: The changed fields / record data to sync.
        """
        self._sync_sequence += 1
        entry = (self._sync_sequence, action, record_id, data)
        self.standard_sync_queue.append(entry)

    def dequeue_standard_sync(
        self,
    ) -> Optional[Tuple[int, str, str, Dict[str, Any]]]:
        """Pop and return the oldest transaction from the FIFO queue.

        Returns None if the queue is empty.
        """
        if not self.standard_sync_queue:
            return None
        return self.standard_sync_queue.popleft()

    def standard_queue_size(self) -> int:
        """Return the number of pending standard sync transactions."""
        return len(self.standard_sync_queue)

    def peek_standard_sync(
        self,
    ) -> Optional[Tuple[int, str, str, Dict[str, Any]]]:
        """View the oldest FIFO transaction without removing it."""
        if not self.standard_sync_queue:
            return None
        return self.standard_sync_queue[0]

    # ==================================================================
    # BINARY HEAP OPERATIONS  (Data Structure #4)
    # ==================================================================

    def enqueue_priority_sync(
        self,
        severity: int,
        action: str,
        record_id: str,
        data: Dict[str, Any],
    ) -> None:
        """Add an *urgent* transaction to the priority heap.

        Lower **severity** values indicate higher priority (min-heap).

        Typical severity scale:
            ``1`` = safety-critical
            ``2`` = compliance / regulatory
            ``3`` = business-impacting
            ``4`` = routine
            ``5`` = cosmetic
        """
        # Use time.time() as tie-breaker so earlier submissions win when
        # severities are equal.
        entry = (severity, time.time(), action, record_id, data)
        heapq.heappush(self.priority_sync_heap, entry)

    def dequeue_priority_sync(
        self,
    ) -> Optional[Tuple[int, float, str, str, Dict[str, Any]]]:
        """Pop and return the highest-priority transaction.

        Returns None if the heap is empty.
        """
        if not self.priority_sync_heap:
            return None
        return heapq.heappop(self.priority_sync_heap)

    def priority_queue_size(self) -> int:
        """Return the number of pending priority transactions."""
        return len(self.priority_sync_heap)

    def peek_priority_sync(
        self,
    ) -> Optional[Tuple[int, float, str, str, Dict[str, Any]]]:
        """View the highest-priority transaction without removing it."""
        if not self.priority_sync_heap:
            return None
        return self.priority_sync_heap[0]

    # ==================================================================
    # SYNC PROCESSING
    # ==================================================================

    def process_sync_queue(self, max_items: int = 10) -> List[Dict[str, Any]]:
        """Simulate syncing pending transactions back to the server.

        Priority transactions are **always** drained first (safety-critical
        items must not wait behind standard edits), then standard FIFO
        transactions are drained up to *max_items* total.

        Returns:
            A list of result dicts, each describing one processed transaction::

                {
                    "type": "priority" | "standard",
                    "action": str,
                    "record_id": str,
                    "severity": int | None,
                    "status": "synced",
                    "processed_at": "ISO-8601 timestamp",
                }
        """
        results: List[Dict[str, Any]] = []
        now_iso = datetime.now(timezone.utc).isoformat()

        # 1. Drain ALL priority items first.
        while self.priority_sync_heap:
            severity, _ts, action, record_id, data = heapq.heappop(
                self.priority_sync_heap
            )
            results.append(
                {
                    "type": "priority",
                    "action": action,
                    "record_id": record_id,
                    "severity": severity,
                    "data": data,
                    "status": "synced",
                    "processed_at": now_iso,
                }
            )

        # 2. Drain up to *max_items* from the FIFO queue.
        processed = 0
        while self.standard_sync_queue and processed < max_items:
            _seq, action, record_id, data = self.standard_sync_queue.popleft()
            results.append(
                {
                    "type": "standard",
                    "action": action,
                    "record_id": record_id,
                    "severity": None,
                    "data": data,
                    "status": "synced",
                    "processed_at": now_iso,
                }
            )
            processed += 1

        return results

    def get_pending_sync_count(self) -> int:
        """Total pending = priority heap size + FIFO queue size."""
        return self.priority_queue_size() + self.standard_queue_size()

    # ==================================================================
    # TRIE OPERATIONS  (Data Structure #5)
    # ==================================================================

    def _ensure_trie(self) -> None:
        """Lazily initialize the search trie on first use."""
        if self.search_trie is None:
            self.search_trie = TrieNode()

    def index_for_search(self, record_id: str, name: str) -> None:
        """Index a record's name in the prefix tree for autocomplete.

        Args:
            record_id: The full cache key (``"Account:ACC-001"``).
            name: The human-readable record name to index.
        """
        self._ensure_trie()
        assert self.search_trie is not None
        self.search_trie.insert(name, record_id)

    def search_by_prefix(self, prefix: str) -> List[str]:
        """Return matching cache keys whose indexed names start with *prefix*.

        Search is case-insensitive.  Returns an empty list when the trie
        has not been initialised or no matches are found.
        """
        if self.search_trie is None:
            return []
        return self.search_trie.starts_with(prefix)

    def remove_from_search_index(
        self, record_id: str, name: str
    ) -> None:
        """Remove a record from the trie by name.

        Safe to call when the trie hasn't been initialised (no-op).
        """
        if self.search_trie is None:
            return
        self.search_trie.delete(name, record_id)

    # ==================================================================
    # UTILITY
    # ==================================================================

    def get_cache_stats(self) -> Dict[str, Any]:
        """Return a comprehensive statistics dictionary.

        Suitable for monitoring dashboards or logging.
        """
        cm_stats = self.cache_manager.get_stats()
        return {
            "total_records": self._total_records,
            "records_by_type": dict(self._record_count_by_type),
            "standard_queue_size": self.standard_queue_size(),
            "priority_queue_size": self.priority_queue_size(),
            "pending_sync_total": self.get_pending_sync_count(),
            "dependency_edges": sum(
                len(v) for v in self.dependency_graph.values()
            ),
            "trie_initialized": self.search_trie is not None,
            "cache_manager": cm_stats,
        }

    def clear_all(self) -> None:
        """Reset every data structure and counter.

        Useful for testing or re-initialising the processor with fresh data.
        """
        self.record_cache.clear()
        self.dependency_graph.clear()
        self.standard_sync_queue.clear()
        self.priority_sync_heap.clear()
        self.search_trie = None
        self.cache_manager.clear()
        self._record_count_by_type = {t: 0 for t in ALL_TYPES}
        self._total_records = 0
        self._sync_sequence = 0

    def get_record_count_for_type(self, obj_type: str) -> int:
        """Return the number of cached records of the given type."""
        return self._record_count_by_type.get(obj_type, 0)
