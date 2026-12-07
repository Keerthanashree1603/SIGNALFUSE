"""
SIGNALFUSE – Hotspot Ranking Module
Transparent scoring of incident-dense locations with documented formula.
"""
import pandas as pd
import numpy as np


SCORING_FORMULA = """
Hotspot Score Formula
─────────────────────
score = w_vol * norm(volume) + w_recency * norm(recency) + w_critical * norm(critical_pct)

Weights:
  w_vol      = 0.50  (total incident volume)
  w_recency  = 0.30  (fraction of incidents in last 90 days)
  w_critical = 0.20  (fraction of High/Critical priority incidents)

Normalisation: min-max within the dataset.

Limitations:
  • Score is relative within this dataset only.
  • Does NOT represent a verified risk probability.
  • Relies on the quality and completeness of input data.
  • Historical anomaly deviation not included when data is insufficient.
"""


def _minmax(series: pd.Series) -> pd.Series:
    mn, mx = series.min(), series.max()
    if mx == mn:
        return pd.Series(0.5, index=series.index)
    return (series - mn) / (mx - mn)


def rank_hotspots(df: pd.DataFrame) -> pd.DataFrame:
    """
    Compute transparent hotspot scores per location.
    Returns a ranked DataFrame with scoring breakdown.
    """
    if df.empty:
        return pd.DataFrame()

    df = df.copy()

    # Ensure date column is datetime
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        latest_date = df["date"].max()
        cutoff = latest_date - pd.Timedelta(days=90)
    else:
        latest_date = None
        cutoff = None

    stats = []
    for loc, grp in df.groupby("location"):
        volume = len(grp)

        # Recency
        if cutoff is not None and "date" in grp.columns:
            recent = grp[grp["date"] >= cutoff]
            recency_frac = len(recent) / volume if volume > 0 else 0
        else:
            recency_frac = 0.0

        # Priority
        if "priority" in grp.columns:
            high_crit = grp["priority"].str.lower().isin(["high", "critical"]).sum()
            critical_frac = high_crit / volume if volume > 0 else 0
        else:
            critical_frac = 0.0

        # Category breakdown
        if "category" in grp.columns:
            top_cat = grp["category"].value_counts().idxmax()
            cat_breakdown = grp["category"].value_counts().to_dict()
        else:
            top_cat = "N/A"
            cat_breakdown = {}

        # Coordinates (median)
        lat = grp["latitude"].median() if "latitude" in grp.columns else None
        lon = grp["longitude"].median() if "longitude" in grp.columns else None

        stats.append({
            "location":        loc,
            "total_incidents": volume,
            "recency_fraction": round(recency_frac, 4),
            "critical_fraction": round(critical_frac, 4),
            "top_category":    top_cat,
            "category_breakdown": cat_breakdown,
            "latitude":        lat,
            "longitude":       lon,
        })

    result = pd.DataFrame(stats)
    if result.empty:
        return result

    # Compute normalised components
    result["norm_volume"]   = _minmax(result["total_incidents"])
    result["norm_recency"]  = _minmax(result["recency_fraction"])
    result["norm_critical"] = _minmax(result["critical_fraction"])

    # Weighted score
    result["hotspot_score"] = (
        0.50 * result["norm_volume"] +
        0.30 * result["norm_recency"] +
        0.20 * result["norm_critical"]
    ).round(4)

    result["rank"] = result["hotspot_score"].rank(ascending=False, method="min").astype(int)
    result = result.sort_values("rank")

    return result
