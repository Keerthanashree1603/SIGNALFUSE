"""
SIGNALFUSE – MapReduce Tests
Tests mapper, shuffle, reducer, edge cases, and independent validation.
"""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pytest
from signalfuse.mapreduce import (
    mapper, shuffle_and_group, reducer,
    map_location_category, map_location, map_category,
    map_time_period, reduce_sum, run_mapreduce_job, run_all_jobs
)


# ─────────────────────── Fixtures ─────────────────────────────────────────────

SAMPLE_RECORDS = [
    {"location": "Downtown Core", "category": "Road Damage",   "date": "2024-03-15", "priority": "High"},
    {"location": "Downtown Core", "category": "Road Damage",   "date": "2024-03-20", "priority": "Low"},
    {"location": "Downtown Core", "category": "Water Leak",    "date": "2024-03-22", "priority": "High"},
    {"location": "North District","category": "Road Damage",   "date": "2024-02-10", "priority": "Medium"},
    {"location": "North District","category": "Power Outage",  "date": "2024-02-15", "priority": "Critical"},
    {"location": "South District","category": "Graffiti",      "date": "2024-01-05", "priority": "Low"},
]

MALFORMED_RECORDS = [
    {},                                         # completely empty
    {"location": "",  "category": "Flooding"},  # missing location
    {"location": "Old Town", "category": ""},   # missing category
    {"location": None,"category": None},        # null fields
    {"location": "nan","category": "nan"},      # string "nan"
]


# ─────────────────────── Mapper Tests ─────────────────────────────────────────

class TestMapper:
    def test_basic_mapping(self):
        pairs, skipped = mapper(SAMPLE_RECORDS, map_location_category)
        assert len(pairs) == 6, f"Expected 6 pairs, got {len(pairs)}"

    def test_mapper_key_format(self):
        pairs, _ = mapper(SAMPLE_RECORDS, map_location_category)
        for key, value in pairs:
            assert isinstance(key, tuple), "Key must be a tuple"
            assert len(key) == 2,          "Key must be (location, category)"
            assert value == 1,             "Value must be 1"

    def test_mapper_by_location(self):
        pairs, _ = mapper(SAMPLE_RECORDS, map_location)
        assert len(pairs) == 6
        keys = [p[0] for p in pairs]
        assert "Downtown Core" in keys
        assert "North District" in keys

    def test_mapper_by_category(self):
        pairs, _ = mapper(SAMPLE_RECORDS, map_category)
        assert len(pairs) == 6

    def test_mapper_empty_input(self):
        pairs, skipped = mapper([], map_location_category)
        assert pairs == [], "Empty input should yield no pairs"
        assert skipped == 0

    def test_mapper_malformed_records(self):
        pairs, skipped = mapper(MALFORMED_RECORDS, map_location_category)
        # All malformed records should be skipped (no valid location+category)
        assert len(pairs) == 0, f"Malformed records should yield no valid pairs, got {len(pairs)}"
        assert skipped == len(MALFORMED_RECORDS)

    def test_mapper_mixed_valid_invalid(self):
        mixed = SAMPLE_RECORDS + MALFORMED_RECORDS
        pairs, skipped = mapper(mixed, map_location_category)
        assert len(pairs) == 6, "Only valid records should produce pairs"
        assert skipped == len(MALFORMED_RECORDS)

    def test_time_period_mapper(self):
        pairs, _ = mapper(SAMPLE_RECORDS, map_time_period)
        assert len(pairs) == 6
        keys = [p[0] for p in pairs]
        assert "2024-03" in keys
        assert "2024-02" in keys
        assert "2024-01" in keys

    def test_time_period_invalid_date(self):
        bad_date_records = [{"date": "not-a-date"}, {"date": ""}, {"date": None}]
        pairs, skipped = mapper(bad_date_records, map_time_period)
        assert len(pairs) == 0
        assert skipped == 3


# ─────────────────────── Shuffle Tests ────────────────────────────────────────

class TestShuffle:
    def test_grouping_by_key(self):
        pairs = [
            (("A", "X"), 1), (("A", "X"), 1),
            (("B", "Y"), 1), (("A", "X"), 1),
        ]
        grouped = shuffle_and_group(pairs)
        assert grouped[("A", "X")] == [1, 1, 1]
        assert grouped[("B", "Y")] == [1]

    def test_empty_pairs(self):
        grouped = shuffle_and_group([])
        assert grouped == {}

    def test_single_pair(self):
        pairs = [("loc1", 1)]
        grouped = shuffle_and_group(pairs)
        assert grouped == {"loc1": [1]}

    def test_all_unique_keys(self):
        pairs = [("A", 1), ("B", 2), ("C", 3)]
        grouped = shuffle_and_group(pairs)
        assert len(grouped) == 3


# ─────────────────────── Reducer Tests ────────────────────────────────────────

class TestReducer:
    def test_sum_reduction(self):
        grouped = {
            ("Downtown Core", "Road Damage"): [1, 1, 1],
            ("North District", "Road Damage"): [1],
        }
        result = reducer(grouped, reduce_sum)
        assert result[("Downtown Core", "Road Damage")] == 3
        assert result[("North District", "Road Damage")] == 1

    def test_empty_grouped(self):
        result = reducer({}, reduce_sum)
        assert result == {}


# ─────────────────────── Full Pipeline Tests ──────────────────────────────────

class TestFullPipeline:
    def test_location_category_pipeline(self):
        job = run_mapreduce_job(
            SAMPLE_RECORDS, map_location_category, reduce_sum,
            job_name="Test Job"
        )
        results = job["results"]
        assert results[("Downtown Core", "Road Damage")] == 2
        assert results[("Downtown Core", "Water Leak")]  == 1
        assert results[("North District","Road Damage")] == 1
        assert results[("South District","Graffiti")]    == 1

    def test_by_location_pipeline(self):
        job = run_mapreduce_job(SAMPLE_RECORDS, map_location, reduce_sum)
        assert job["results"]["Downtown Core"] == 3
        assert job["results"]["North District"] == 2
        assert job["results"]["South District"] == 1

    def test_by_category_pipeline(self):
        job = run_mapreduce_job(SAMPLE_RECORDS, map_category, reduce_sum)
        assert job["results"]["Road Damage"] == 3
        assert job["results"]["Water Leak"]  == 1
        assert job["results"]["Power Outage"] == 1
        assert job["results"]["Graffiti"]    == 1

    def test_timing_present(self):
        job = run_mapreduce_job(SAMPLE_RECORDS, map_location, reduce_sum)
        assert "timing" in job
        assert job["timing"]["total_seconds"] >= 0

    def test_run_all_jobs(self):
        jobs = run_all_jobs(SAMPLE_RECORDS)
        assert "location_category" in jobs
        assert "by_location" in jobs
        assert "by_category" in jobs
        assert "by_time_period" in jobs
        assert "location_priority" in jobs

    def test_empty_input_pipeline(self):
        job = run_mapreduce_job([], map_location_category, reduce_sum)
        assert job["results"] == {}
        assert job["input_records"] == 0


# ─────────────────────── Independent Validation Tests ─────────────────────────

class TestIndependentValidation:
    """Compare MapReduce results with direct Pandas aggregation."""

    def test_location_count_matches_pandas(self):
        import pandas as pd
        df = pd.DataFrame(SAMPLE_RECORDS)
        expected = df.groupby("location").size().to_dict()

        job = run_mapreduce_job(SAMPLE_RECORDS, map_location, reduce_sum)
        mr_result = job["results"]

        for loc, count in expected.items():
            assert mr_result.get(loc) == count, (
                f"Mismatch for {loc}: pandas={count}, mapreduce={mr_result.get(loc)}"
            )

    def test_category_count_matches_pandas(self):
        import pandas as pd
        df = pd.DataFrame(SAMPLE_RECORDS)
        expected = df.groupby("category").size().to_dict()

        job = run_mapreduce_job(SAMPLE_RECORDS, map_category, reduce_sum)
        mr_result = job["results"]

        for cat, count in expected.items():
            assert mr_result.get(cat) == count, (
                f"Mismatch for {cat}: pandas={count}, mapreduce={mr_result.get(cat)}"
            )
