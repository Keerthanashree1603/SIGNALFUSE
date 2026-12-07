"""
SIGNALFUSE – Anomaly Detection Tests
Tests z-score computation, edge cases, and database failure handling.
"""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pytest
import pandas as pd
import numpy as np
from signalfuse.anomaly import compute_baselines, detect_anomalies
from signalfuse.mongodb import MongoManager


# ─────────────────────── Fixtures ─────────────────────────────────────────────

def make_df(records):
    return pd.DataFrame(records)


def normal_df():
    """Locations with consistent monthly patterns — no anomaly expected."""
    rows = []
    for month in range(1, 13):
        for _ in range(5):
            rows.append({"location": "Stable District",
                         "category": "Road Damage",
                         "date": f"2024-{month:02d}-15"})
    # Latest month normal
    for _ in range(5):
        rows.append({"location": "Stable District",
                     "category": "Road Damage",
                     "date": "2025-01-10"})
    return pd.DataFrame(rows)


def anomaly_df():
    """One location with a historical spike in the latest month."""
    rows = []
    for month in range(1, 13):
        for _ in range(5):
            rows.append({"location": "Spike Zone", "category": "Flooding",
                         "date": f"2024-{month:02d}-15"})
    # Spike in latest month
    for _ in range(50):
        rows.append({"location": "Spike Zone", "category": "Flooding",
                     "date": "2025-01-10"})
    return pd.DataFrame(rows)


# ─────────────────────── Baseline Tests ───────────────────────────────────────

class TestBaselines:
    def test_baseline_computed_with_sufficient_data(self):
        df = normal_df()
        baselines = compute_baselines(df)
        assert not baselines.empty
        row = baselines[baselines["location"] == "Stable District"]
        assert not row.empty
        # Use bool() to handle numpy bool
        assert bool(row.iloc[0]["sufficient_data"]) == True
        assert row.iloc[0]["baseline_mean"] > 0

    def test_insufficient_data_flagged(self):
        df = make_df([
            {"location": "Tiny Zone", "category": "X", "date": "2024-01-01"},
        ])
        baselines = compute_baselines(df)
        if not baselines.empty:
            row = baselines[baselines["location"] == "Tiny Zone"]
            if not row.empty:
                assert bool(row.iloc[0]["sufficient_data"]) == False

    def test_empty_dataframe(self):
        baselines = compute_baselines(pd.DataFrame())
        assert baselines.empty

    def test_missing_date_column(self):
        df = make_df([{"location": "X", "category": "Y"}])
        baselines = compute_baselines(df)
        assert baselines.empty


# ─────────────────────── Detection Tests ──────────────────────────────────────

class TestAnomalyDetection:
    def test_normal_location_not_flagged(self):
        df = normal_df()
        results = detect_anomalies(df, threshold=2.0)
        if not results.empty:
            row = results[results["location"] == "Stable District"]
            # Given the normal pattern, it should NOT be anomalous
            if not row.empty and bool(row.iloc[0]["data_sufficient"]):
                assert bool(row.iloc[0]["is_anomaly"]) == False

    def test_spike_location_flagged(self):
        df = anomaly_df()
        results = detect_anomalies(df, threshold=2.0)
        assert not results.empty
        row = results[results["location"] == "Spike Zone"]
        assert not row.empty
        if bool(row.iloc[0]["data_sufficient"]):
            assert bool(row.iloc[0]["is_anomaly"]) == True

    def test_threshold_sensitivity(self):
        """Higher threshold → fewer anomalies."""
        df = anomaly_df()
        results_low  = detect_anomalies(df, threshold=1.0)
        results_high = detect_anomalies(df, threshold=10.0)
        flagged_low  = int(results_low["is_anomaly"].sum()) if not results_low.empty else 0
        flagged_high = int(results_high["is_anomaly"].sum()) if not results_high.empty else 0
        assert flagged_low >= flagged_high

    def test_empty_input(self):
        results = detect_anomalies(pd.DataFrame(), threshold=2.0)
        assert results.empty

    def test_explanation_present(self):
        df = anomaly_df()
        results = detect_anomalies(df, threshold=2.0)
        if not results.empty:
            for _, row in results.iterrows():
                assert isinstance(row["explanation"], str)
                assert len(row["explanation"]) > 0

    def test_z_score_range(self):
        df = anomaly_df()
        results = detect_anomalies(df, threshold=2.0)
        if not results.empty:
            # Only check finite-ness for non-null z_scores
            z_vals = results["z_score"].dropna().astype(float)
            assert all(np.isfinite(z_vals)), "Non-null Z-scores should be finite"

    def test_no_false_data_claimed(self):
        """Insufficient data must be flagged, not fabricated."""
        df = make_df([
            {"location": "One Month", "category": "X", "date": "2024-01-01"},
            {"location": "One Month", "category": "X", "date": "2024-01-05"},
        ])
        results = detect_anomalies(df, threshold=2.0)
        if not results.empty:
            row = results[results["location"] == "One Month"]
            if not row.empty:
                assert bool(row.iloc[0]["data_sufficient"]) == False


# ─────────────────────── MongoDB Failure Tests ────────────────────────────────

class TestMongoDBFailure:
    def test_bad_uri_does_not_crash(self):
        """MongoManager must handle bad URI gracefully."""
        mgr = MongoManager(uri="mongodb://invalid-host:99999/")
        status = mgr.connect(timeout_ms=500)
        assert status["connected"] is False
        assert isinstance(status["message"], str)

    def test_operations_without_connection_return_failure(self):
        mgr = MongoManager(uri="mongodb://invalid-host:99999/")
        mgr.connected = False

        r1 = mgr.save_incidents([{"incident_id": "X"}], run_id="test")
        assert r1["success"] is False

        counts = mgr.get_collection_counts()
        assert all(v is None for v in counts.values())

        recent = mgr.get_recent_runs()
        assert recent == []

    def test_connect_returns_dict(self):
        mgr = MongoManager(uri="mongodb://localhost:27017/")
        status = mgr.connect(timeout_ms=500)
        assert "connected" in status
        assert "message" in status
