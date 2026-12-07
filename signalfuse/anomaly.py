"""
SIGNALFUSE – Anomaly Detection Module
Explainable z-score-based anomaly detection with safeguards.
"""
import pandas as pd
import numpy as np


def compute_baselines(df: pd.DataFrame) -> pd.DataFrame:
    """
    Compute per-location monthly incident counts and a historical baseline
    (mean of all months except the latest).
    Returns a DataFrame with baseline statistics.
    """
    if "date" not in df.columns:
        return pd.DataFrame()

    df = df.copy()
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df = df.dropna(subset=["date", "location"])
    df["month_year"] = df["date"].dt.to_period("M")

    monthly = (
        df.groupby(["location", "month_year"])
          .size()
          .reset_index(name="count")
    )
    monthly["month_year_str"] = monthly["month_year"].astype(str)

    if monthly.empty:
        return pd.DataFrame()

    latest_period = monthly["month_year"].max()

    records = []
    for loc, grp in monthly.groupby("location"):
        historical = grp[grp["month_year"] < latest_period]
        current_row = grp[grp["month_year"] == latest_period]

        n_historical = len(historical)
        current_count = int(current_row["count"].sum()) if not current_row.empty else 0

        if n_historical < 2:
            records.append({
                "location": loc,
                "current_count": current_count,
                "baseline_mean": None,
                "baseline_std": None,
                "n_months_historical": n_historical,
                "sufficient_data": False,
            })
            continue

        baseline_mean = historical["count"].mean()
        baseline_std  = historical["count"].std(ddof=1)

        records.append({
            "location":           loc,
            "current_count":      current_count,
            "baseline_mean":      round(baseline_mean, 2),
            "baseline_std":       round(baseline_std, 2),
            "n_months_historical": n_historical,
            "sufficient_data":    True,
        })

    return pd.DataFrame(records)


def detect_anomalies(df: pd.DataFrame, threshold: float = 2.0) -> pd.DataFrame:
    """
    Detect locations with anomalously high incident counts.
    Uses z-score against historical monthly baselines.
    Returns annotated DataFrame with anomaly flags and explanations.
    """
    baselines = compute_baselines(df)
    if baselines.empty:
        return pd.DataFrame()

    rows = []
    for _, row in baselines.iterrows():
        loc = row["location"]
        current = row["current_count"]
        sufficient = row["sufficient_data"]

        if not sufficient:
            explanation = (
                f"Insufficient historical data ({row['n_months_historical']} months). "
                "Need at least 2 months to compute a baseline."
            )
            rows.append({
                "location":        loc,
                "current_count":   current,
                "baseline_mean":   None,
                "baseline_std":    None,
                "difference":      None,
                "z_score":         None,
                "threshold":       threshold,
                "is_anomaly":      False,
                "data_sufficient": False,
                "explanation":     explanation,
            })
            continue

        mean = row["baseline_mean"]
        std  = row["baseline_std"]

        if std is None or std == 0:
            explanation = (
                f"Zero variance in historical data (all months had ~{mean:.1f} incidents). "
                "Z-score undefined; flagged as potential anomaly if deviation exists."
            )
            z_score = None
            diff = current - mean
            is_anomaly = abs(diff) > 0
        else:
            diff = current - mean
            z_score = diff / std
            is_anomaly = abs(z_score) > threshold

            if is_anomaly:
                direction = "above" if diff > 0 else "below"
                explanation = (
                    f"Current month: {current} incidents. "
                    f"Historical mean: {mean:.1f} ± {std:.1f}. "
                    f"Z-score: {z_score:.2f} ({direction} threshold ±{threshold}). "
                    f"This location is statistically unusual compared to its own history."
                )
            else:
                explanation = (
                    f"Current month: {current} incidents. "
                    f"Historical mean: {mean:.1f} ± {std:.1f}. "
                    f"Z-score: {z_score:.2f} — within normal range (threshold ±{threshold})."
                )

        rows.append({
            "location":        loc,
            "current_count":   current,
            "baseline_mean":   mean,
            "baseline_std":    std,
            "difference":      round(diff, 2) if diff is not None else None,
            "z_score":         round(z_score, 3) if z_score is not None else None,
            "threshold":       threshold,
            "is_anomaly":      is_anomaly,
            "data_sufficient": True,
            "explanation":     explanation,
        })

    result = pd.DataFrame(rows)
    if not result.empty and "z_score" in result.columns:
        result = result.sort_values("z_score", ascending=False, na_position="last")
    return result
