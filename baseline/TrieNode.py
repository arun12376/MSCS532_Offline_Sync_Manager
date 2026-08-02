"""Prefix Tree (Trie) for offline predictive search / autocomplete.

Used by OfflineSyncProcessor to index record names so field technicians
can quickly find records by typing partial name prefixes --- even without
a network connection.

All words are stored lowercased for case-insensitive search.
"""

from typing import Dict, List, Optional


class TrieNode:
    """A node in the prefix tree (Trie).

    Each node represents a character in one or more indexed words.
    Terminal nodes (is_end_of_word=True) carry the record_ids whose
    names end at that position.
    """

    def __init__(self) -> None:
        # Child nodes keyed by the next character (single-char strings).
        self.children: Dict[str, "TrieNode"] = {}

        # True when this node completes at least one indexed word.
        self.is_end_of_word: bool = False

        # Record IDs whose full (lowercased) name ends at this node.
        # Multiple records can share the same name, hence the list.
        self.record_ids: List[str] = []

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def insert(self, word: str, record_id: str) -> None:
        """Insert *word* into the trie and associate *record_id* with it.

        The word is lowercased before insertion for case-insensitive
        matching.  The record_id is appended to the terminal node's
        ``record_ids`` list.

        Args:
            word: The full record name (e.g. ``"Repair Generator"``).
            record_id: The cache key for the record, typically
                ``"WorkOrder:WO-001"``.
        """
        node = self
        for char in word.lower():
            if char not in node.children:
                node.children[char] = TrieNode()
            node = node.children[char]

        node.is_end_of_word = True
        # Avoid duplicates if the same record is indexed twice.
        if record_id not in node.record_ids:
            node.record_ids.append(record_id)

    def search(self, word: str) -> bool:
        """Return True if *word* exists as a complete entry in the trie.

        Search is case-insensitive.
        """
        node = self._get_node(word.lower())
        return node is not None and node.is_end_of_word

    def starts_with(self, prefix: str) -> List[str]:
        """Return all record_ids whose indexed name begins with *prefix*.

        Traverses to the node for *prefix*, then recursively collects
        all record_ids from that node and its descendants.

        Returns an empty list if the prefix does not exist in the trie.
        Search is case-insensitive.
        """
        node = self._get_node(prefix.lower())
        if node is None:
            return []
        return node._collect_all_ids()

    def delete(self, word: str, record_id: str) -> bool:
        """Remove a single *record_id* association from *word*.

        This only removes the record_id from the terminal node's list;
        it does NOT prune empty nodes from the trie (keep the structure
        for potential future insertions).

        Returns:
            True if the record_id was found and removed, False otherwise.
        """
        node = self._get_node(word.lower())
        if node is None or not node.is_end_of_word:
            return False
        if record_id in node.record_ids:
            node.record_ids.remove(record_id)
            # If no more records end here, mark accordingly.
            if not node.record_ids:
                node.is_end_of_word = False
            return True
        return False

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _get_node(self, prefix: str) -> Optional["TrieNode"]:
        """Traverse the trie along *prefix* and return the final node.

        Returns None if *prefix* does not exist in the trie.
        """
        node = self
        for char in prefix:
            if char not in node.children:
                return None
            node = node.children[char]
        return node

    def _collect_all_ids(self) -> List[str]:
        """Recursively collect all record_ids from this node's subtree.

        Used by ``starts_with()`` to gather matches beyond the exact
        prefix node.
        """
        results: List[str] = []

        # Collect from this node first.
        results.extend(self.record_ids)

        # Then recurse into every child.
        for child in self.children.values():
            results.extend(child._collect_all_ids())

        return results
