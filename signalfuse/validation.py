"""
SIGNALFUSE – Validation Module
Independently computes expected aggregations and compares with MapReduce results.
"""
import pandas as pd


def validate_mapreduce_results(df: pd.DataFrame, mr_jobs: dict) -> dict:
    """
    Independently compute expected aggregations using Pandas and compare
    with MapReduce output. Returns a validation report.
    """
    report = {}

    # ── Validate Job 2: By Location ─────────────────────────────────────────
    expected_loc = (
        df.dropna(subset=["location"])
          .groupby("location")
          .size()
          .to_dict()
    )
    mr_loc = mr_jobs.get("by_location", {}).get("results", {})
    loc_match = _compare_dicts(expected_loc, mr_loc)
    report["by_location"] = {
        "status": "PASS" if loc_match["match"] else "FAIL",
        "expected_keys": len(expected_loc),
        "mr_keys":       len(mr_loc),
        "mismatches":    loc_match["mismatches"][:5],  # show up to 5
        "max_diff":      loc_match["max_diff"],
    }

    # ── Validate Job 3: By Category ──────────────────────────────────────────
    expected_cat = (
        df.dropna(subset=["category"])
          .groupby("category")
          .size()
          .to_dict()
    )
    mr_cat = mr_jobs.get("by_category", {}).get("results", {})
    cat_match = _compare_dicts(expected_cat, mr_cat)
    report["by_category"] = {
        "status": "PASS" if cat_match["match"] else "FAIL",
        "expected_keys": len(expected_cat),
        "mr_keys":       len(mr_cat),
        "mismatches":    cat_match["mismatches"][:5],
        "max_diff":      cat_match["max_diff"],
    }

    # ── Validate Job 1: (Location × Category) ───────────────────────────────
    expected_lc = (
        df.dropna(subset=["location", "category"])
          .groupby(["location", "category"])
          .size()
          .to_dict()
    )
    mr_lc = mr_jobs.get("location_category", {}).get("results", {})
    # MR keys are tuples; Pandas keys are tuples too when grouped by multiple cols
    lc_match = _compare_dicts(expected_lc, mr_lc)
    report["location_category"] = {
        "status": "PASS" if lc_match["match"] else "FAIL",
        "expected_keys": len(expected_lc),
        "mr_keys":       len(mr_lc),
        "mismatches":    lc_match["mismatches"][:5],
        "max_diff":      lc_match["max_diff"],
    }

    # ── Overall ──────────────────────────────────────────────────────────────
    all_pass = all(v["status"] == "PASS" for v in report.values())
    report["overall"] = "PASS" if all_pass else "FAIL"

    return report


def _compare_dicts(expected: dict, actual: dict) -> dict:
    """Return match status and mismatches between two count dicts."""
    mismatches = []
    all_keys = set(expected) | set(actual)
    max_diff = 0
    for k in all_keys:
        e = expected.get(k, 0)
        a = actual.get(k, 0)
        diff = abs(e - a)
        if diff > 0:
            mismatches.append({"key": str(k), "expected": e, "actual": a, "diff": diff})
            max_diff = max(max_diff, diff)
    return {
        "match": len(mismatches) == 0,
        "mismatches": sorted(mismatches, key=lambda x: -x["diff"]),
        "max_diff": max_diff,
    }
