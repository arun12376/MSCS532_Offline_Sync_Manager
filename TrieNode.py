"""Prefix Tree (Trie) for offline predictive search / autocomplete.

Used by OfflineSyncProcessor to index record names so field technicians
can quickly find records by typing partial name prefixes --- even without
a network connection.

All words are stored lowercased for case-insensitive search.

----
Phase 3 Optimization (August 2026)
----

**Node pruning on delete.**  The baseline ``delete()`` removed the
``record_id`` but never pruned empty non-root nodes.  Over many
insert/delete cycles dead nodes accumulated indefinitely, bloating
memory and slowing every subsequent DFS.  The new implementation walks
the insertion path backward after removal and deletes any node that has
become childless and non-terminal.

    Example: after inserting then deleting "xyz", the baseline kept
    three orphaned nodes (x-y-z) in the trie forever.  The optimised
    version prunes all three.

**Behaviour preserved.**  ``insert``, ``search``, ``starts_with``, and
``delete`` maintain their original signatures and semantics.  The only
observable difference is reduced memory growth under churn.
"""

from typing import Dict, List, Optional


class TrieNode:
    """A node in the prefix tree (Trie).

    Each node represents a character in one or more indexed words.
    Terminal nodes (``is_end_of_word=True``) carry the ``record_ids`` whose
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

        Phase 3 change — node pruning:
            After removing the record_id, this method walks back up the
            insertion path and deletes any node that has become childless
            and non-terminal.  This prevents dead nodes from accumulating
            over many insert/delete cycles.

            Example: after inserting then deleting "xyz", the baseline
            kept three orphaned nodes (x-y-z) in the trie forever.  The
            optimised version prunes all three.

        Returns:
            True if the record_id was found and removed, False otherwise.
        """
        word_lower = word.lower()

        # ---- Step 1: traverse to the terminal node, recording the path ----
        # We need the full path (char, node) pairs so we can walk backward
        # during the pruning phase.  root is path[0] with char=None.
        path: List[tuple] = [(None, self)]  # (char_used_to_reach_node, node)
        node = self
        for char in word_lower:
            if char not in node.children:
                return False  # word not in trie
            node = node.children[char]
            path.append((char, node))

        # ---- Step 2: verify terminal node ----
        if not node.is_end_of_word:
            return False
        if record_id not in node.record_ids:
            return False

        # ---- Step 3: remove the record_id ----
        node.record_ids.remove(record_id)
        if not node.record_ids:
            # No more records terminate here.
            node.is_end_of_word = False

        # ---- Step 4: prune empty nodes bottom-up ----
        # Walk from the terminal node back toward the root.  A node is
        # "empty" (dead) when it has no children AND no records end at it.
        # We stop at the first non-empty node encountered — everything
        # below it was part of the just-deleted word's exclusive suffix.
        #
        # We never delete the root node itself (i > 0 guard).
        for i in range(len(path) - 1, 0, -1):
            char, current = path[i]
            _, parent = path[i - 1]

            # A node is dead when:
            #   1. No children (empty dict)
            #   2. No records terminate here (not is_end_of_word)
            #   3. Not the root (guaranteed by range start)
            if not current.children and not current.is_end_of_word:
                # Detach this node from its parent.
                if parent is not None and char in parent.children:
                    del parent.children[char]
                # Continue upward — this node's parent may now also be empty.
            else:
                # This node still serves a purpose (has other children or
                # is a terminal for another record).  Stop pruning.
                break

        return True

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
