"""
SIGNALFUSE – Genuine MapReduce Implementation
Python standard-library MapReduce (no Hadoop, no distributed system).
Clearly labelled as single-machine MapReduce for educational purposes.
"""
import time
import itertools
from collections import defaultdict
from typing import Callable, Iterable, Any


# ─────────────────────────────────────────────
# Core MapReduce Engine
# ─────────────────────────────────────────────

def mapper(records: Iterable[dict], map_fn: Callable) -> list[tuple]:
    """
    MAPPER PHASE
    Applies map_fn to each record and collects (key, value) pairs.
    Skips malformed records gracefully.
    """
    pairs = []
    skipped = 0
    for rec in records:
        try:
            result = map_fn(rec)
            if result is None:
                skipped += 1
                continue
            if isinstance(result, list):
                pairs.extend(result)
            else:
                pairs.append(result)
        except Exception:
            skipped += 1
    return pairs, skipped


def shuffle_and_group(pairs: list[tuple]) -> dict:
    """
    SHUFFLE / GROUPING PHASE
    Groups values by identical keys.
    Returns {key: [v1, v2, ...]}
    """
    grouped = defaultdict(list)
    for key, value in pairs:
        grouped[key].append(value)
    return dict(grouped)


def reducer(grouped: dict, reduce_fn: Callable) -> dict:
    """
    REDUCER PHASE
    Applies reduce_fn to each group and returns {key: aggregated_value}.
    """
    results = {}
    for key, values in grouped.items():
        try:
            results[key] = reduce_fn(key, values)
        except Exception:
            results[key] = None
    return results


def run_mapreduce_job(records: list[dict], map_fn: Callable, reduce_fn: Callable,
                      job_name: str = "MapReduce Job") -> dict:
    """
    Full MapReduce pipeline with timing and metadata.
    Returns a result dict with phases, outputs, and execution statistics.
    """
    t0 = time.perf_counter()

    # — MAP —
    t_map_start = time.perf_counter()
    pairs, skipped = mapper(records, map_fn)
    t_map_end = time.perf_counter()

    # — SHUFFLE —
    t_shuf_start = time.perf_counter()
    grouped = shuffle_and_group(pairs)
    t_shuf_end = time.perf_counter()

    # — REDUCE —
    t_red_start = time.perf_counter()
    results = reducer(grouped, reduce_fn)
    t_red_end = time.perf_counter()

    t1 = time.perf_counter()

    return {
        "job_name":       job_name,
        "input_records":  len(records),
        "skipped_records": skipped,
        "mapper_pairs":   len(pairs),
        "unique_keys":    len(grouped),
        "output_keys":    len(results),
        "results":        results,
        "sample_pairs":   pairs[:20],        # first 20 mapper outputs for display
        "grouped_sample": {k: v for k, v in list(grouped.items())[:5]},
        "timing": {
            "map_seconds":     round(t_map_end - t_map_start, 4),
            "shuffle_seconds": round(t_shuf_end - t_shuf_start, 4),
            "reduce_seconds":  round(t_red_end - t_red_start, 4),
            "total_seconds":   round(t1 - t0, 4),
        },
    }


# ─────────────────────────────────────────────
# Job Definitions
# ─────────────────────────────────────────────

# JOB 1: Incidents by (Location, Category)
def map_location_category(record: dict):
    loc = record.get("location")
    cat = record.get("category")
    if loc is None or cat is None:
        return None
    loc = str(loc).strip()
    cat = str(cat).strip()
    if not loc or not cat or loc.lower() in ("nan", "none") or cat.lower() in ("nan", "none"):
        return None
    return ((loc, cat), 1)

def reduce_sum(key, values):
    return sum(values)


# JOB 2: Incidents by Location
def map_location(record: dict):
    loc = record.get("location")
    if loc is None:
        return None
    loc = str(loc).strip()
    if not loc or loc.lower() in ("nan", "none"):
        return None
    return (loc, 1)


# JOB 3: Incidents by Category
def map_category(record: dict):
    cat = record.get("category")
    if cat is None:
        return None
    cat = str(cat).strip()
    if not cat or cat.lower() in ("nan", "none"):
        return None
    return (cat, 1)


# JOB 4: Incidents by Month-Year (temporal)
def map_time_period(record: dict):
    date_val = record.get("date")
    if date_val is None:
        return None
    try:
        import pandas as pd
        from datetime import datetime
        # Handle pandas Timestamp objects directly
        if hasattr(date_val, "year") and hasattr(date_val, "month"):
            return (f"{date_val.year}-{date_val.month:02d}", 1)
        date_str = str(date_val).strip()
        if not date_str or date_str.lower() in ("nan", "none", "nat"):
            return None
        for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%m/%d/%Y"):
            try:
                dt = datetime.strptime(date_str[:10], fmt)
                return (f"{dt.year}-{dt.month:02d}", 1)
            except ValueError:
                continue
        return None
    except Exception:
        return None


# JOB 5: Priority distribution by Location
def map_location_priority(record: dict):
    loc = record.get("location")
    if loc is None:
        return None
    loc = str(loc).strip()
    if not loc or loc.lower() in ("nan", "none"):
        return None
    pri = str(record.get("priority") or "Unknown").strip()
    return (loc, {"priority": pri, "count": 1})

def reduce_priority_summary(key, values):
    from collections import Counter
    prio_counts = Counter(v["priority"] for v in values)
    return {"total": len(values), "priority_breakdown": dict(prio_counts)}


def run_all_jobs(records: list[dict]) -> dict:
    """Run all five MapReduce jobs and return their results."""
    jobs = {}

    jobs["location_category"] = run_mapreduce_job(
        records, map_location_category, reduce_sum,
        job_name="Job 1: Incidents by (Location × Category)"
    )
    jobs["by_location"] = run_mapreduce_job(
        records, map_location, reduce_sum,
        job_name="Job 2: Incidents by Location"
    )
    jobs["by_category"] = run_mapreduce_job(
        records, map_category, reduce_sum,
        job_name="Job 3: Incidents by Category"
    )
    jobs["by_time_period"] = run_mapreduce_job(
        records, map_time_period, reduce_sum,
        job_name="Job 4: Incidents by Month-Year"
    )
    jobs["location_priority"] = run_mapreduce_job(
        records, map_location_priority, reduce_priority_summary,
        job_name="Job 5: Priority Summary by Location"
    )
    return jobs
