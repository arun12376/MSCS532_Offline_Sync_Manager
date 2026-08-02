"""Performance benchmarking harness for the Offline Field Service App.

Phase 3 — measures each data structure operation at progressive scales
(1K, 10K, 50K records) and compares baseline vs. optimised implementations.

Usage::

    python benchmark.py                          # optimised only, all scales
    python benchmark.py --quick                  # single run, 1K only
    python benchmark.py --variant baseline       # measure baseline code
    python benchmark.py --variant optimized      # measure optimised code (default)
    python benchmark.py --scales 1000,10000      # specific scales
    python benchmark.py --runs 5                 # median of 5 runs

Output:
    benchmark_results.json  — timing and memory metrics for each scale/operation.
    Also prints a human-readable summary table.
"""

import argparse
import gc
import importlib.util
import json
import os
import random
import sys
import time
import tracemalloc
from typing import Any, Callable, Dict, List, Optional, Tuple

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
SCALES = [1000, 10000, 50000]
DEFAULT_RUNS = 3

# Type distribution for realistic seeding: 25% Account, 30% WorkOrder,
# 25% WorkOrderLineItem, 20% ServiceAppointment.
TYPE_WEIGHTS = [
    ("Account", 0.25),
    ("WorkOrder", 0.30),
    ("WorkOrderLineItem", 0.25),
    ("ServiceAppointment", 0.20),
]


def pick_type(rng: random.Random) -> str:
    """Pick a random object type weighted by realistic distribution."""
    r = rng.random()
    cumulative = 0.0
    for t, w in TYPE_WEIGHTS:
        cumulative += w
        if r <= cumulative:
            return t
    return "Account"


def load_baseline() -> Tuple[Any, Any, Any]:
    """Load the baseline (pre-optimisation) versions of the three modules.

    Uses ``importlib`` to load from the ``baseline/`` directory and
    registers them in ``sys.modules`` so that cross-module imports
    (e.g. ``OfflineSyncProcessor`` importing ``CacheManager``) resolve
    to the baseline versions.

    Must be called BEFORE any import of the real modules, otherwise
    the cached real versions in ``sys.modules`` will be used instead.
    """
    baseline_dir = os.path.join(os.path.dirname(__file__), "baseline")

    def _load(name: str, filename: str) -> Any:
        path = os.path.join(baseline_dir, filename)
        spec = importlib.util.spec_from_file_location(name, path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load baseline module: {path}")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
        return module

    # Order matters: TrieNode first (no deps), then CacheManager (no deps
    # on project modules), then OfflineSyncProcessor (imports both).
    trie_mod = _load("TrieNode", "TrieNode.py")
    cache_mod = _load("CacheManager", "CacheManager.py")
    osp_mod = _load("OfflineSyncProcessor", "OfflineSyncProcessor.py")

    return (
        osp_mod.OfflineSyncProcessor,
        cache_mod.CacheManager,
        trie_mod.TrieNode,
    )


# ---------------------------------------------------------------------------
# Data generators
# ---------------------------------------------------------------------------

# Name pools for realistic but deterministic data generation.
FIRST_NAMES = [
    "Acme", "Beta", "Global", "Pacific", "Atlas", "Summit", "Valley",
    "Coastal", "Northern", "Eastern", "Central", "Urban", "Metro", "Delta",
    "Omega", "Phoenix", "Titan", "Apex", "Horizon", "Pinnacle",
]
LAST_NAMES = [
    "Corp", "Industries", "Enterprises", "Solutions", "Technologies",
    "Services", "Group", "Holdings", "Partners", "Logistics",
]
WO_VERBS = [
    "Repair", "Replace", "Inspect", "Maintain", "Install", "Upgrade",
    "Calibrate", "Test", "Clean", "Configure", "Assemble", "Diagnose",
    "Overhaul", "Retrofit", "Decommission",
]
WO_NOUNS = [
    "Generator", "Transformer", "Pump", "Motor", "Compressor", "Valve",
    "Conveyor", "Boiler", "Chiller", "Switchgear", "Turbine", "Fan",
    "Filter", "Sensor", "Controller",
]
WLI_VERBS = ["Replace", "Inspect", "Clean", "Calibrate", "Lubricate", "Test"]
WLI_NOUNS = [
    "Oil Filter", "Bearing", "Belt", "Gasket", "Seal", "Spring",
    "Circuit Board", "Fuse", "Cable", "Connector", "Valve Seat",
    "Impeller", "Diaphragm", "Thermocouple", "Actuator",
]


def generate_name(rng: random.Random, style: str = "account") -> str:
    """Generate a deterministic but varied record name."""
    if style == "account":
        return f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}"
    elif style == "workorder":
        return f"{rng.choice(WO_VERBS)} {rng.choice(WO_NOUNS)}"
    elif style == "lineitem":
        return f"{rng.choice(WLI_VERBS)} {rng.choice(WLI_NOUNS)}"
    else:
        return f"Service Visit - {rng.choice(WO_NOUNS)}"


# Pool of shared names for controlled duplication (exercises trie duplicate path).
SHARED_NAMES = [
    "Replace Oil Filter",
    "Inspect Bearings",
    "Calibrate Sensors",
    "Replace Air Filter",
    "Lubricate Chain Drive",
]


def generate_shared_name(rng: random.Random, idx: int) -> str:
    """Every 5th record gets a shared name to exercise trie duplicate detection."""
    if idx % 5 == 0:
        return rng.choice(SHARED_NAMES)
    return None  # caller generates unique name


# ---------------------------------------------------------------------------
# Benchmark runner
# ---------------------------------------------------------------------------


def benchmark(
    scale: int,
    runs: int,
    OSPClass: Any,
    CacheClass: Any,
    TrieClass: Any,
) -> Dict[str, Any]:
    """Run full benchmark at a given scale.

    Args:
        scale: Number of records to seed.
        runs: Number of measurement runs (median is reported).
        OSPClass: OfflineSyncProcessor class (baseline or optimised).
        CacheClass: CacheManager class (baseline or optimised).
        TrieClass: TrieNode class (baseline or optimised).

    Returns:
        Dict of benchmark metrics ready for JSON serialisation.
    """
    results: Dict[str, Any] = {"scale": scale, "runs": runs}
    rng = random.Random(42)  # deterministic seed

    # Pre-generate all data so generation time doesn't pollute measurements.
    # Each record needs a parent cached first, so we interleave types.
    records: List[Tuple[str, Dict[str, Any]]] = []
    parent_ids: List[str] = []  # account IDs for WorkOrder parents
    wo_ids: List[str] = []  # WorkOrder IDs for WLI/SA parents

    for i in range(scale):
        typ = pick_type(rng)
        rec_id = f"{typ[:3].upper()}-{i:06d}"

        if typ == "Account":
            name = generate_name(rng, "account")
            rec = {"id": rec_id, "name": name, "type": typ, "status": "Active"}
            parent_ids.append(rec_id)
        elif typ == "WorkOrder":
            name = generate_name(rng, "workorder")
            shared = generate_shared_name(rng, i)
            parent = rng.choice(parent_ids) if parent_ids else "ROOT-000000"
            rec = {
                "id": rec_id,
                "name": shared if shared else name,
                "type": typ,
                "account_id": parent,
                "status": "Pending",
                "priority": "Medium",
            }
            wo_ids.append(rec_id)
        elif typ in ("WorkOrderLineItem", "ServiceAppointment"):
            name = generate_name(rng, "lineitem" if typ == "WorkOrderLineItem" else "appointment")
            shared = generate_shared_name(rng, i)
            parent = rng.choice(wo_ids) if wo_ids else "WO-000000"
            if typ == "WorkOrderLineItem":
                rec = {
                    "id": rec_id,
                    "name": shared if shared else name,
                    "type": typ,
                    "work_order_id": parent,
                    "quantity": 1,
                    "unit_price": 0.0,
                }
            else:
                rec = {
                    "id": rec_id,
                    "name": shared if shared else name,
                    "type": typ,
                    "work_order_id": parent,
                    "status": "Scheduled",
                    "scheduled_date": None,
                    "technician_id": None,
                }
        else:
            continue

        records.append((typ, rec))

    # ---- Phase: Seed ----
    seed_times: List[float] = []
    for _ in range(runs):
        osp = OSPClass()
        # Override per-type limit for benchmarking at scale
        osp.MAX_PER_TYPE = scale
        gc.collect()
        t0 = time.perf_counter()
        for typ, rec in records:
            osp.cache_record(typ, rec)
        t1 = time.perf_counter()
        seed_times.append(t1 - t0)

    results["seed_time_s"] = _median(seed_times)
    results["seed_rate_ops_per_s"] = round(scale / results["seed_time_s"], 1)
    results["records_cached"] = osp._total_records

    # Capture memory after seeding
    gc.collect()
    tracemalloc.start()
    _osp = OSPClass()
    _osp.MAX_PER_TYPE = scale
    for typ, rec in records:
        _osp.cache_record(typ, rec)
    current_mem, peak_mem = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    results["memory_current_mb"] = round(current_mem / (1024 * 1024), 2)
    results["memory_peak_mb"] = round(peak_mem / (1024 * 1024), 2)
    results["memory_per_record_b"] = round(
        current_mem / max(results["records_cached"], 1), 1
    )
    del _osp

    # ---- Phase: HashMap lookups ----
    # 3N lookups (mix of hits and misses)
    lookup_times: List[float] = []
    for _ in range(runs):
        gc.collect()
        t0 = time.perf_counter()
        for i in range(scale * 3):
            idx = i % len(records)
            typ, rec = records[idx]
            osp.lookup_record(typ, rec["id"])
        t1 = time.perf_counter()
        lookup_times.append(t1 - t0)
    results["hashmap_lookup_ops_per_s"] = round(
        (scale * 3 * runs) / sum(lookup_times), 1
    )

    # ---- Phase: get_all_records_of_type ----
    gat_times: List[float] = []
    for _ in range(runs):
        gc.collect()
        t0 = time.perf_counter()
        for typ in ["Account", "WorkOrder", "WorkOrderLineItem", "ServiceAppointment"]:
            osp.get_all_records_of_type(typ)
        t1 = time.perf_counter()
        gat_times.append(t1 - t0)
    results["get_all_of_type_ms"] = round(_median(gat_times) * 1000, 3)

    # ---- Phase: Dependency chain traversal ----
    chain_times: List[float] = []
    # Build a list of IDs at different depths for measurement
    chain_ids = [r[1]["id"] for r in records if r[0] == "WorkOrderLineItem"][:100]
    for _ in range(runs):
        gc.collect()
        t0 = time.perf_counter()
        for rid in chain_ids:
            osp.get_dependency_chain(rid)
        t1 = time.perf_counter()
        chain_times.append(t1 - t0)
    n_chains = max(len(chain_ids), 1)
    results["dep_chain_avg_us"] = round(
        (_median(chain_times) / n_chains) * 1_000_000, 1
    )

    # ---- Phase: FIFO Queue ----
    fifo_times: List[float] = []
    n_fifo = min(scale, 10000)
    for _ in range(runs):
        gc.collect()
        t0 = time.perf_counter()
        for i in range(n_fifo):
            osp.enqueue_standard_sync("update", f"R-{i}", {"v": i})
        for _ in range(n_fifo):
            osp.dequeue_standard_sync()
        t1 = time.perf_counter()
        fifo_times.append(t1 - t0)
    results["fifo_ops_per_s"] = round((n_fifo * 2 * runs) / sum(fifo_times), 1)

    # ---- Phase: Priority Heap ----
    heap_times: List[float] = []
    n_heap = min(scale, 10000)
    for _ in range(runs):
        gc.collect()
        t0 = time.perf_counter()
        for i in range(n_heap):
            osp.enqueue_priority_sync(rng.randint(1, 5), "update", f"R-{i}", {"v": i})
        for _ in range(n_heap):
            osp.dequeue_priority_sync()
        t1 = time.perf_counter()
        heap_times.append(t1 - t0)
    results["heap_ops_per_s"] = round((n_heap * 2 * runs) / sum(heap_times), 1)

    # ---- Phase: Trie search ----
    # Prefix searches on real prefixes from cached names
    prefixes = ["acm", "rep", "gen", "cal", "mai", "cle", "tes", "ins", "bet", "glo",
                "nor", "pac", "sum", "urb", "del", "pho"]
    trie_times: List[float] = []
    for _ in range(runs):
        gc.collect()
        t0 = time.perf_counter()
        for pfx in prefixes * (max(scale // 100, 1)):
            osp.search_by_prefix(pfx)
        t1 = time.perf_counter()
        trie_times.append(t1 - t0)
    n_searches = len(prefixes) * max(scale // 100, 1)
    results["trie_search_avg_us"] = round(
        (_median(trie_times) / n_searches) * 1_000_000, 1
    )

    # ---- Phase: Trie churn (insert/delete cycles) ----
    # Verify pruning: insert then delete churn records, confirm they're gone.
    if osp.search_trie is not None:
        churn_ids: List[str] = []
        for _ in range(scale // 10):
            rid = f"CHURN-{rng.randint(0, 999999):06d}"
            osp.index_for_search(rid, f"ChurnRecord_{rid}")
            churn_ids.append(rid)
        for rid in churn_ids:
            osp.remove_from_search_index(rid, f"ChurnRecord_{rid}")
        # Verify deleted records are not searchable (pruning worked)
        results["trie_churn_deleted_searchable"] = len(
            osp.search_by_prefix("churnrecord")
        )

    # ---- Phase: CacheManager standalone ----
    cache_times: List[float] = []
    cm_scale = min(scale, 20000)  # cap at 20K for eviction benchmark
    cm = CacheClass(l1_capacity=100, l2_capacity=1000, l3_capacity=10000)
    for _ in range(runs):
        gc.collect()
        t0 = time.perf_counter()
        for i in range(cm_scale):
            cm.put(f"K{i}", {"i": i})
        t1 = time.perf_counter()
        cache_times.append(t1 - t0)
    results["cache_put_ops_per_s"] = round(
        (cm_scale * runs) / sum(cache_times), 1
    )
    results["cache_evictions"] = cm.evictions
    stats = cm.get_stats()
    results["cache_hit_rate"] = stats["hit_rate"]

    return results


def _median(values: List[float]) -> float:
    """Return the median of a list of floats."""
    if not values:
        return 0.0
    sorted_vals = sorted(values)
    n = len(sorted_vals)
    if n % 2 == 1:
        return sorted_vals[n // 2]
    return (sorted_vals[n // 2 - 1] + sorted_vals[n // 2]) / 2.0


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Benchmark the Offline Field Service App data structures."
    )
    parser.add_argument(
        "--variant",
        choices=["optimized", "baseline"],
        default="optimized",
        help="Which code version to benchmark (default: optimized).",
    )
    parser.add_argument(
        "--scales",
        type=str,
        default="1000,10000,50000",
        help="Comma-separated dataset sizes (default: 1000,10000,50000).",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=DEFAULT_RUNS,
        help=f"Number of measurement runs, median reported (default: {DEFAULT_RUNS}).",
    )
    parser.add_argument(
        "--quick",
        action="store_true",
        help="Quick mode: single run at 1K scale only.",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help="Output JSON file path (default: benchmark_results[_baseline].json).",
    )
    args = parser.parse_args()

    scales = [1000] if args.quick else [int(s.strip()) for s in args.scales.split(",")]
    runs = 1 if args.quick else args.runs

    # Load the right code version
    if args.variant == "baseline":
        OSPClass, CacheClass, TrieClass = load_baseline()
        variant_label = "baseline"
    else:
        # Import the optimised (current) versions
        from OfflineSyncProcessor import OfflineSyncProcessor as OSPClass  # noqa: E402
        from CacheManager import CacheManager as CacheClass  # noqa: E402
        from TrieNode import TrieNode as TrieClass  # noqa: E402
        variant_label = "optimized"

    print(f"\n{'=' * 70}")
    print(f"  Offline Field Service App - Phase 3 Benchmark")
    print(f"  Variant: {variant_label}")
    print(f"  Scales: {scales} | Runs: {runs}")
    print(f"{'=' * 70}\n")

    all_results: List[Dict[str, Any]] = []

    for scale in scales:
        print(f"  Benchmarking at scale {scale:,} records ...", end=" ", flush=True)
        result = benchmark(scale, runs, OSPClass, CacheClass, TrieClass)
        result["variant"] = variant_label
        all_results.append(result)
        print("done.")

        # Print key metrics
        print(f"    Seed:        {result['seed_time_s']:.2f}s "
              f"({result['seed_rate_ops_per_s']:,.0f} ops/s)")
        print(f"    Memory:      {result['memory_current_mb']:.1f} MB "
              f"({result['memory_per_record_b']:.0f} B/record)")
        print(f"    Lookup:      {result['hashmap_lookup_ops_per_s']:,.0f} ops/s")
        print(f"    GetByType:   {result['get_all_of_type_ms']:.3f} ms")
        print(f"    DepChain:    {result['dep_chain_avg_us']:.1f} us avg")
        print(f"    FIFO:        {result['fifo_ops_per_s']:,.0f} ops/s")
        print(f"    Heap:        {result['heap_ops_per_s']:,.0f} ops/s")
        print(f"    TrieSearch:  {result['trie_search_avg_us']:.1f} us avg")
        if "trie_churn_deleted_searchable" in result:
            print(f"    TrieChurn:   deleted records still searchable: "
                  f"{result['trie_churn_deleted_searchable']}")
        print(f"    CachePut:    {result['cache_put_ops_per_s']:,.0f} ops/s "
              f"(evictions: {result['cache_evictions']})")
        print()

    # Write output
    output_path = args.output or f"benchmark_results_{variant_label}.json"
    with open(output_path, "w") as f:
        json.dump(all_results, f, indent=2)
    print(f"  Results written to: {output_path}")
    print(f"{'=' * 70}\n")


if __name__ == "__main__":
    main()
