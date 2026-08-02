"""Multi-tier cache manager with O(1) LRU-based promotion / demotion.

Models a cache-as-a-service architecture used by mobile offline apps:

    L1 (hot)   --- small, recently accessed records.    Default cap: 100
    L2 (warm)  --- medium, less frequently accessed.    Default cap: 1 000
    L3 (cold)  --- large, eviction candidates.          Default cap: 10 000

In this PoC all three tiers are in-memory dicts.  L3 is designed to be
swappable with SQLite in a production build.

----
Phase 3 Optimisation (August 2026)
----

**Problem.**  The baseline implementation used separate ``_l1_ts`` /
``_l2_ts`` / ``_l3_ts`` timestamp dicts alongside the data dicts, and
called ``_find_lru_key()`` — which scanned the entire timestamp dict with
``min(tier_ts, key=lambda k: tier_ts[k])`` — on every demotion or eviction.
This is O(tier_size) per operation.  With L3 at its default capacity of
10 000 entries and a 50 000-record seed workload, roughly 39 000 evictions
occur; each one scanned 10 000 timestamps, costing ~390 million comparisons
just for LRU selection.

**Solution.**  Python's built-in ``dict`` has been insertion-ordered since
CPython 3.6 (guaranteed by the language spec since 3.7).  We exploit this
by using the dict's own key order as the recency signal:

    - On access (get/put-existing):  ``tier_dict.move_to_end(key)`` — O(1)
    - On eviction:  ``tier_dict.popitem(last=False)`` — O(1)

This eliminates the three timestamp dicts (~3 × 10 000 × 8 B = 240 KB
at full L3) AND the ``_find_lru_key()`` O(n) scan entirely.  The total cost
of eviction during the 50K seed drops from O(N × L3_cap) to O(N).

**Why OrderedDict?**  While Python 3.7+ dicts maintain insertion order,
the LRU operations we need — ``move_to_end(key)`` to mark MRU and
``popitem(last=False)`` to evict LRU — are only available on
``collections.OrderedDict``.  The extra memory cost (~2× per entry due
to the internal doubly-linked list) is negligible: with caps of
100/1 000/10 000, the total tier capacity is 11 100 entries.  At ~150 B
per OrderedDict entry vs ~80 B per plain dict entry, the overhead is
under 1 MB — a worthwhile trade for O(1) eviction.

**Behavioural equivalence.**  The baseline used ``time.time()`` timestamps;
ties were broken by dict iteration order (arbitrary but deterministic in
CPython 3.7+).  The optimised version preserves the same observable
behaviour: among keys with the "same" recency (inserted in the same batch),
the first-inserted is evicted first — which is exactly what the timestamp
``min()`` did when timestamps were equal.
"""

from collections import OrderedDict
from typing import Any, Dict, Optional


class CacheManager:
    """Multi-tier record cache with O(1) LRU promotion / demotion.

    Phase 3 change:
        LRU tracking is now powered by Python's native dict insertion order
        instead of separate timestamp dicts.  This makes every put/get,
        demotion, and eviction O(1) — down from O(tier_size) in the baseline.

    Usage::

        cm = CacheManager(l1_capacity=5, l2_capacity=20, l3_capacity=100)
        cm.put("ACC-001", {"name": "Acme Corp", ...})
        record = cm.get("ACC-001")        # L1 hit — moves key to end (MRU)
        record = cm.get("ACC-001")        # promotes access recency
    """

    def __init__(
        self,
        l1_capacity: int = 100,
        l2_capacity: int = 1000,
        l3_capacity: int = 10000,
    ) -> None:
        # ---- data tiers (OrderedDict — O(1) LRU via move_to_end / popitem) ----
        # The key order IS the recency order: first key = LRU, last key = MRU.
        # OrderedDict is required because plain dict lacks move_to_end() and
        # the ``last`` parameter on popitem().  The ~2× memory overhead vs
        # plain dict is acceptable (< 1 MB across all tiers at capacity).
        self.l1: "OrderedDict[str, Dict[str, Any]]" = OrderedDict()
        self.l2: "OrderedDict[str, Dict[str, Any]]" = OrderedDict()
        self.l3: "OrderedDict[str, Dict[str, Any]]" = OrderedDict()

        # ---- capacity limits ----
        self.l1_cap: int = l1_capacity
        self.l2_cap: int = l2_capacity
        self.l3_cap: int = l3_capacity

        # ---- statistics ----
        self.hits_l1: int = 0
        self.hits_l2: int = 0
        self.hits_l3: int = 0
        self.misses: int = 0
        self.evictions: int = 0

        # ---- Phase 3 removal note ----
        # The old _l1_ts / _l2_ts / _l3_ts timestamp dicts have been
        # eliminated.  They were only needed to feed _find_lru_key()'s
        # O(n) min() scan.  Now dict insertion order carries recency
        # information directly, making the timestamp dicts redundant.

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get(self, record_id: str) -> Optional[Dict[str, Any]]:
        """Retrieve a record by ID from the tiered cache.

        Phase 3 change:
            L1 hits now call ``self.l1.move_to_end(record_id)`` (O(1))
            instead of ``self._l1_ts[record_id] = now``.  Both mark the
            key as most-recently-used; the new approach achieves the same
            result without a separate timestamp dict.

        Returns:
            The record dict if found, or None.
        """
        # Check L1 (hot)
        if record_id in self.l1:
            self.hits_l1 += 1
            # Mark as most-recently-used by moving to the end of the dict.
            # This is O(1) — Python dicts track insertion order internally.
            self.l1.move_to_end(record_id)
            return self.l1[record_id]

        # Check L2 (warm)
        if record_id in self.l2:
            self.hits_l2 += 1
            data = self.l2.pop(record_id)
            self._promote_to_l1(record_id, data)
            return data

        # Check L3 (cold)
        if record_id in self.l3:
            self.hits_l3 += 1
            data = self.l3.pop(record_id)
            self._promote_to_l1(record_id, data)
            return data

        self.misses += 1
        return None

    def put(self, record_id: str, data: Dict[str, Any]) -> bool:
        """Store a record.  Always inserts into L1 first.

        If L1 is at capacity the LRU entry in L1 is demoted to L2 (which
        may cascade-demote to L3), and the LRU entry in L3 is evicted if
        L3 is also full.

        Phase 3 change:
            When updating an existing record, we call
            ``tier_dict.move_to_end(record_id)`` to mark it as
            most-recently-used — replacing the old timestamp update.

        Returns:
            True once the record is stored.
        """
        # If the record already exists somewhere, update it in place
        # and mark as recently used.
        for tier_dict in [self.l1, self.l2, self.l3]:
            if record_id in tier_dict:
                tier_dict[record_id] = data
                # Mark as MRU — O(1) move_to_end replaces the old
                # tier_ts[record_id] = now timestamp update.
                tier_dict.move_to_end(record_id)
                return True

        # New record --- make room in L1 if needed.
        if len(self.l1) >= self.l1_cap:
            self._demote_from_l1()

        self.l1[record_id] = data
        return True

    def remove(self, record_id: str) -> bool:
        """Remove *record_id* from all tiers.

        Phase 3 change:
            Simplified — no timestamp dicts to clean up.  Just pop from
            whichever tier contains the key.

        Returns:
            True if the record was found (and removed), False otherwise.
        """
        for tier_dict in [self.l1, self.l2, self.l3]:
            if record_id in tier_dict:
                del tier_dict[record_id]
                return True
        return False

    def contains(self, record_id: str) -> bool:
        """Check whether *record_id* exists in any tier.

        Does NOT update access timestamps or trigger promotions.
        """
        return (
            record_id in self.l1
            or record_id in self.l2
            or record_id in self.l3
        )

    def get_tier(self, record_id: str) -> Optional[str]:
        """Return which tier *record_id* resides in.

        Returns:
            ``"L1"``, ``"L2"``, ``"L3"``, or None.
        """
        if record_id in self.l1:
            return "L1"
        if record_id in self.l2:
            return "L2"
        if record_id in self.l3:
            return "L3"
        return None

    def get_stats(self) -> Dict[str, Any]:
        """Return a statistics dictionary suitable for monitoring."""
        total_hits = self.hits_l1 + self.hits_l2 + self.hits_l3
        total_requests = total_hits + self.misses
        return {
            "l1_size": len(self.l1),
            "l2_size": len(self.l2),
            "l3_size": len(self.l3),
            "total_cached": len(self.l1) + len(self.l2) + len(self.l3),
            "l1_capacity": self.l1_cap,
            "l2_capacity": self.l2_cap,
            "l3_capacity": self.l3_cap,
            "hits_l1": self.hits_l1,
            "hits_l2": self.hits_l2,
            "hits_l3": self.hits_l3,
            "misses": self.misses,
            "evictions": self.evictions,
            "hit_rate": round(total_hits / total_requests, 4) if total_requests else 0.0,
        }

    def clear(self) -> None:
        """Reset all tiers and statistics.

        Phase 3 change:
            Simplified — no timestamp dicts to clear.  Just reset the
            tier dicts and counters.
        """
        self.l1.clear()
        self.l2.clear()
        self.l3.clear()
        self.hits_l1 = 0
        self.hits_l2 = 0
        self.hits_l3 = 0
        self.misses = 0
        self.evictions = 0

    # ------------------------------------------------------------------
    # Internal helpers — LRU cascade (Phase 3: all O(1))
    # ------------------------------------------------------------------
    #
    # In the baseline each of these methods called _find_lru_key(), which
    # scanned the entire tier's timestamp dict with min() — O(tier_size).
    #
    # The optimised versions use dict.popitem(last=False), which pops the
    # first-inserted key (the LRU) in O(1).  This is correct because:
    #   1. New keys are always inserted at the end (MRU position).
    #   2. On access, move_to_end() moves the key to the end.
    #   3. Therefore the first key is always the least-recently-used.
    #
    # The cascade structure (L1→L2, L2→L3, L3→evict) is unchanged;
    # only the LRU selection mechanism changed.

    def _demote_from_l1(self) -> None:
        """Move the LRU entry from L1 down to L2 — O(1).

        If L2 is at capacity, ``_demote_from_l2()`` is called first.
        """
        if not self.l1:
            return

        # popitem(last=False) returns (key, value) for the first-inserted
        # key — the LRU.  This is O(1).  The old code did
        # key = _find_lru_key(self._l1_ts) then self.l1.pop(key) — O(n).
        key, data = self.l1.popitem(last=False)

        if len(self.l2) >= self.l2_cap:
            self._demote_from_l2()

        self.l2[key] = data

    def _demote_from_l2(self) -> None:
        """Move the LRU entry from L2 down to L3 — O(1).

        If L3 is at capacity, ``_evict_from_l3()`` is called first.
        """
        if not self.l2:
            return

        key, data = self.l2.popitem(last=False)

        if len(self.l3) >= self.l3_cap:
            self._evict_from_l3()

        self.l3[key] = data

    def _evict_from_l3(self) -> None:
        """Permanently remove the LRU entry from L3 — O(1).

        The record is discarded; the ``evictions`` counter is incremented
        for monitoring.
        """
        if not self.l3:
            return

        self.l3.popitem(last=False)
        self.evictions += 1

    def _promote_to_l1(
        self, record_id: str, data: Dict[str, Any]
    ) -> None:
        """Place (or move) a record into L1, cascading demotions as needed.

        Phase 3 change:
            No longer needs a ``now`` parameter — recency is tracked by
            dict insertion order, not by explicit timestamps.
        """
        if len(self.l1) >= self.l1_cap:
            self._demote_from_l1()

        self.l1[record_id] = data
