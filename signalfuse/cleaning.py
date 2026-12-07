"""
SIGNALFUSE – Data Cleaning Module
Handles normalisation, missing-value detection, duplicate removal, and quality scoring.
"""
import pandas as pd
import numpy as np
from datetime import datetime


def clean_dataframe(df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """
    Clean the raw incident DataFrame.
    Returns (cleaned_df, quality_report).
    """
    report = {}
    original_len = len(df)
    report["original_records"] = original_len

    df = df.copy()

    # --- 1. Strip whitespace from string columns ---
    str_cols = df.select_dtypes(include="object").columns
    for col in str_cols:
        df[col] = df[col].astype(str).str.strip()
        df[col] = df[col].replace({"": np.nan, "nan": np.nan, "None": np.nan})

    # --- 2. Duplicate detection (exact row) ---
    dup_mask = df.duplicated(keep="first")
    report["duplicates_removed"] = int(dup_mask.sum())
    df = df[~dup_mask].reset_index(drop=True)

    # --- 3. Missing value analysis ---
    missing = df.isnull().sum()
    report["missing_per_column"] = missing[missing > 0].to_dict()
    report["rows_with_any_missing"] = int(df.isnull().any(axis=1).sum())

    # --- 4. Date validation ---
    date_issues = 0
    if "date" in df.columns:
        def parse_date(d):
            if pd.isna(d):
                return pd.NaT
            for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%m/%d/%Y", "%d/%m/%Y"):
                try:
                    return datetime.strptime(str(d), fmt)
                except ValueError:
                    continue
            return pd.NaT

        df["date_parsed"] = df["date"].apply(parse_date)
        date_issues = int(df["date_parsed"].isna().sum())
        report["invalid_dates"] = date_issues
        df["date"] = df["date_parsed"].dt.strftime("%Y-%m-%d")
        df.drop(columns=["date_parsed"], inplace=True)
    else:
        report["invalid_dates"] = 0

    # --- 5. Numeric conversion for lat/lon ---
    for col in ["latitude", "longitude"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    # --- 6. Drop rows missing location or category (core fields) ---
    before_core_drop = len(df)
    df_valid = df.dropna(subset=["location", "category"]).reset_index(drop=True)
    report["rows_dropped_missing_core"] = before_core_drop - len(df_valid)

    # --- 7. Normalise text fields ---
    for col in ["location", "category", "subcategory", "status", "priority"]:
        if col in df_valid.columns:
            df_valid[col] = df_valid[col].astype(str).str.strip().str.title()

    # --- 8. Quality score (0-100) ---
    completeness = 1 - (report.get("rows_with_any_missing", 0) / max(original_len, 1))
    dedup_ratio  = 1 - (report["duplicates_removed"] / max(original_len, 1))
    date_ratio   = 1 - (report.get("invalid_dates", 0) / max(original_len, 1))
    core_ratio   = 1 - (report["rows_dropped_missing_core"] / max(original_len, 1))
    report["quality_score"] = round(
        (completeness * 0.3 + dedup_ratio * 0.3 + date_ratio * 0.2 + core_ratio * 0.2) * 100, 1
    )
    report["valid_records"] = len(df_valid)

    return df_valid, report


def get_time_features(df: pd.DataFrame) -> pd.DataFrame:
    """Enrich a cleaned dataframe with year, month, quarter, day-of-week columns."""
    df = df.copy()
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        df["year"]    = df["date"].dt.year
        df["month"]   = df["date"].dt.month
        df["quarter"] = df["date"].dt.quarter
        df["dayofweek"] = df["date"].dt.dayofweek   # 0=Monday
        df["month_year"] = df["date"].dt.to_period("M").astype(str)
    return df
