"""Multi-tier cache manager with LRU-based promotion / demotion.

Models a cache-as-a-service architecture used by mobile offline apps:

    L1 (hot)   --- small, recently accessed records.    Default cap: 100
    L2 (warm)  --- medium, less frequently accessed.    Default cap: 1 000
    L3 (cold)  --- large, eviction candidates.          Default cap: 10 000

In this PoC all three tiers are in-memory dicts. 
"""

import time
from typing import Any, Dict, Optional


class CacheManager:
    """Multi-tier record cache with automatic promotion / demotion.

    Usage::

        cm = CacheManager(l1_capacity=5, l2_capacity=20, l3_capacity=100)
        cm.put("ACC-001", {"name": "Acme Corp", ...})
        record = cm.get("ACC-001")        # L1 hit
        record = cm.get("ACC-001")        # promotes access timestamp
    """

    def __init__(
        self,
        l1_capacity: int = 100,
        l2_capacity: int = 1000,
        l3_capacity: int = 10000,
    ) -> None:
        # ---- data tiers ----
        self.l1: Dict[str, Dict[str, Any]] = {}
        self.l2: Dict[str, Dict[str, Any]] = {}
        self.l3: Dict[str, Dict[str, Any]] = {}

        # ---- access timestamps (epoch seconds) ----
        self._l1_ts: Dict[str, float] = {}
        self._l2_ts: Dict[str, float] = {}
        self._l3_ts: Dict[str, float] = {}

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

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get(self, record_id: str) -> Optional[Dict[str, Any]]:
        """Retrieve a record by ID from the tiered cache.
        Returns: The record dict if found, or None.
        """
        now = time.time()

        # Check L1 (hot)
        if record_id in self.l1:
            self.hits_l1 += 1
            self._l1_ts[record_id] = now
            return self.l1[record_id]

        # Check L2 (warm)
        if record_id in self.l2:
            self.hits_l2 += 1
            data = self.l2.pop(record_id)
            self._l2_ts.pop(record_id, None)
            self._promote_to_l1(record_id, data, now)
            return data

        # Check L3 (cold)
        if record_id in self.l3:
            self.hits_l3 += 1
            data = self.l3.pop(record_id)
            self._l3_ts.pop(record_id, None)
            self._promote_to_l1(record_id, data, now)
            return data

        self.misses += 1
        return None

    def put(self, record_id: str, data: Dict[str, Any]) -> bool:
        """Store a record.  Always inserts into L1 first.

        If L1 is at capacity the LRU entry in L1 is demoted to L2 (which
        may cascade-demote to L3), and the LRU entry in L3 is evicted if
        L3 is also full.
        Returns:
            True once the record is stored.
        """
        now = time.time()

        # If the record already exists somewhere, update it.
        for tier_dict, tier_ts in [
            (self.l1, self._l1_ts),
            (self.l2, self._l2_ts),
            (self.l3, self._l3_ts),
        ]:
            if record_id in tier_dict:
                tier_dict[record_id] = data
                tier_ts[record_id] = now
                return True

        # New record --- make room in L1 if needed.
        if len(self.l1) >= self.l1_cap:
            self._demote_from_l1()

        self.l1[record_id] = data
        self._l1_ts[record_id] = now
        return True

    def remove(self, record_id: str) -> bool:
        """Remove *record_id* from all tiers.

        Returns:
            True if the record was found (and removed), False otherwise.
        """
        found = False
        for tier_dict, tier_ts in [
            (self.l1, self._l1_ts),
            (self.l2, self._l2_ts),
            (self.l3, self._l3_ts),
        ]:
            if record_id in tier_dict:
                del tier_dict[record_id]
                tier_ts.pop(record_id, None)
                found = True
        return found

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
        """Reset all tiers and statistics."""
        self.l1.clear()
        self.l2.clear()
        self.l3.clear()
        self._l1_ts.clear()
        self._l2_ts.clear()
        self._l3_ts.clear()
        self.hits_l1 = 0
        self.hits_l2 = 0
        self.hits_l3 = 0
        self.misses = 0
        self.evictions = 0

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _find_lru_key(
        self, tier_ts: Dict[str, float]
    ) -> Optional[str]:
        """Return the key with the oldest access timestamp.

        Returns None if *tier_ts* is empty.
        """
        if not tier_ts:
            return None
        return min(tier_ts, key=lambda k: tier_ts[k])  # type: ignore[arg-type]

    def _demote_from_l1(self) -> None:
        """Move the LRU entry from L1 down to L2.

        If L2 is at capacity, ``_demote_from_l2()`` is called first.
        """
        if not self.l1:
            return
        key = self._find_lru_key(self._l1_ts)
        if key is None:
            return
        data = self.l1.pop(key)
        self._l1_ts.pop(key, None)

        if len(self.l2) >= self.l2_cap:
            self._demote_from_l2()

        self.l2[key] = data
        self._l2_ts[key] = time.time()

    def _demote_from_l2(self) -> None:
        """Move the LRU entry from L2 down to L3.

        If L3 is at capacity, ``_evict_from_l3()`` is called first.
        """
        if not self.l2:
            return
        key = self._find_lru_key(self._l2_ts)
        if key is None:
            return
        data = self.l2.pop(key)
        self._l2_ts.pop(key, None)

        if len(self.l3) >= self.l3_cap:
            self._evict_from_l3()

        self.l3[key] = data
        self._l3_ts[key] = time.time()

    def _evict_from_l3(self) -> None:
        """Permanently remove the LRU entry from L3."""
        if not self.l3:
            return
        key = self._find_lru_key(self._l3_ts)
        if key is None:
            return
        del self.l3[key]
        self._l3_ts.pop(key, None)
        self.evictions += 1

    def _promote_to_l1(
        self, record_id: str, data: Dict[str, Any], now: float
    ) -> None:
        """Place (or move) a record into L1, cascading demotions as needed."""
        if len(self.l1) >= self.l1_cap:
            self._demote_from_l1()

        self.l1[record_id] = data
        self._l1_ts[record_id] = now
