
"""
SIGNALFUSE – MongoDB Integration Module
Handles connection, CRUD operations, and graceful degradation.
Never fakes database operations.
"""

import os
import datetime
import pandas as pd
from typing import Optional

try:
    from pymongo import MongoClient, errors as mongo_errors
    from pymongo.collection import Collection
    PYMONGO_AVAILABLE = True
except ImportError:
    PYMONGO_AVAILABLE = False


def make_mongo_safe(value):
    """Convert Pandas and NumPy values into MongoDB-compatible values."""
    if isinstance(value, dict):
        return {
            key: make_mongo_safe(val)
            for key, val in value.items()
        }

    if isinstance(value, (list, tuple)):
        return [make_mongo_safe(item) for item in value]

    # Convert missing values, including NaT and NaN, to None.
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass

    # Convert Pandas timestamps to Python datetimes.
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()

    # Convert NumPy scalar values to standard Python values.
    if hasattr(value, "item") and not isinstance(value, (str, bytes)):
        try:
            return make_mongo_safe(value.item())
        except (ValueError, TypeError, AttributeError):
            pass

    return value


def make_mongo_document_safe(value):
    """Recursively convert dictionary keys and values for MongoDB."""
    if isinstance(value, dict):
        safe = {}

        for key, val in value.items():
            if isinstance(key, tuple):
                safe_key = " | ".join(str(part) for part in key)
            else:
                safe_key = str(key)

            safe[safe_key] = make_mongo_document_safe(val)

        return safe

    if isinstance(value, (list, tuple)):
        return [make_mongo_document_safe(item) for item in value]

    return make_mongo_safe(value)


DB_NAME = "signalfuse_db"

COLLECTIONS = [
    "raw_incidents",
    "mapreduce_results",
    "hotspots",
    "analysis_runs",
]


class MongoManager:
    """Manages a single MongoDB connection for SIGNALFUSE."""

    def __init__(self, uri: Optional[str] = None):
        self.uri = uri or os.getenv(
            "MONGODB_URI",
            "mongodb://localhost:27017/"
        )
        self._client = None
        self._db = None
        self.connected = False
        self.error_msg = None

    # ------------------------------------------------------
    # Connection
    # ------------------------------------------------------
    def connect(self, timeout_ms: int = 3000) -> dict:
        """Connect to MongoDB and return connection status."""
        if not PYMONGO_AVAILABLE:
            self.connected = False
            self.error_msg = "pymongo not installed."
            return {
                "connected": False,
                "message": self.error_msg,
            }

        try:
            self._client = MongoClient(
                self.uri,
                serverSelectionTimeoutMS=timeout_ms,
            )

            self._client.admin.command("ping")
            self._db = self._client[DB_NAME]
            self.connected = True
            self.error_msg = None

            return {
                "connected": True,
                "message": f"Connected to {self.uri} → {DB_NAME}",
            }

        except mongo_errors.ServerSelectionTimeoutError as e:
            self.connected = False
            self.error_msg = f"Connection timeout: {e}"

            return {
                "connected": False,
                "message": self.error_msg,
            }

        except Exception as e:
            self.connected = False
            self.error_msg = str(e)

            return {
                "connected": False,
                "message": self.error_msg,
            }

    def disconnect(self):
        if self._client:
            self._client.close()
            self.connected = False
            self._client = None
            self._db = None

    # ------------------------------------------------------
    # Collection Info
    # ------------------------------------------------------
    def get_collection_counts(self) -> dict:
        """Return document counts for all SIGNALFUSE collections."""
        if not self.connected or self._db is None:
            return {name: None for name in COLLECTIONS}

        counts = {}

        for col_name in COLLECTIONS:
            try:
                counts[col_name] = self._db[col_name].count_documents({})
            except Exception as e:
                counts[col_name] = f"Error: {e}"

        return counts

    # ------------------------------------------------------
    # Raw Incidents
    # ------------------------------------------------------
    def save_incidents(self, records: list[dict], run_id: str) -> dict:
        """Save incidents without duplicating incident_id + run_id."""
        if not self.connected:
            return {
                "success": False,
                "message": "Not connected to MongoDB.",
            }

        col: Collection = self._db["raw_incidents"]
        inserted = 0
        skipped = 0

        for rec in records:
            doc = dict(rec)
            doc["_run_id"] = run_id

            doc = make_mongo_document_safe(doc)

            filt = {
                "incident_id": doc.get("incident_id"),
                "_run_id": run_id,
            }

            result = col.update_one(
                filt,
                {"$setOnInsert": doc},
                upsert=True,
            )

            if result.upserted_id:
                inserted += 1
            else:
                skipped += 1

        return {
            "success": True,
            "inserted": inserted,
            "skipped_duplicates": skipped,
            "collection": "raw_incidents",
        }

    # ------------------------------------------------------
    # MapReduce Results
    # ------------------------------------------------------
    def save_mapreduce_results(
        self,
        mr_jobs: dict,
        run_id: str,
    ) -> dict:
        """Store MapReduce job results in MongoDB."""
        if not self.connected:
            return {
                "success": False,
                "message": "Not connected.",
            }

        col = self._db["mapreduce_results"]
        docs = []

        # Build all documents first.
        for job_name, job_data in mr_jobs.items():
            doc = {
                "_run_id": run_id,
                "job_name": job_name,
                "timing": job_data.get("timing"),
                "input_records": job_data.get("input_records"),
                "output_keys": job_data.get("output_keys"),
                "saved_at": datetime.datetime.utcnow(),
            }

            results = job_data.get("results", {})

            if not isinstance(results, dict):
                results = {}

            # Keep the 20 highest numeric results.
            top_results = sorted(
                results.items(),
                key=lambda item: (
                    item[1]
                    if isinstance(item[1], (int, float))
                    else 0
                ),
                reverse=True,
            )[:20]

            # Convert tuple keys into MongoDB-compatible string keys.
            doc["top_results"] = {
                (
                    " | ".join(str(part) for part in key)
                    if isinstance(key, tuple)
                    else str(key)
                ): value
                for key, value in top_results
            }

            # Convert nested keys and Pandas/NumPy values.
            doc = make_mongo_document_safe(doc)
            docs.append(doc)

        # Insert once, AFTER the loop.
        if docs:
            col.insert_many(docs)

        return {
            "success": True,
            "inserted": len(docs),
            "collection": "mapreduce_results",
        }

    # ------------------------------------------------------
    # Hotspots
    # ------------------------------------------------------
    def save_hotspots(self, hotspot_df, run_id: str) -> dict:
        """Store hotspot ranking results."""
        if not self.connected:
            return {
                "success": False,
                "message": "Not connected.",
            }

        col = self._db["hotspots"]

        records = hotspot_df[
            [
                "location",
                "total_incidents",
                "hotspot_score",
                "rank",
            ]
        ].to_dict("records")

        for record in records:
            record["_run_id"] = run_id
            record["saved_at"] = datetime.datetime.utcnow()

        records = [
            make_mongo_document_safe(record)
            for record in records
        ]

        if records:
            col.insert_many(records)

        return {
            "success": True,
            "inserted": len(records),
            "collection": "hotspots",
        }

    # ------------------------------------------------------
    # Analysis Runs
    # ------------------------------------------------------
    def log_analysis_run(self, summary: dict, run_id: str) -> dict:
        """Log a summary of an analysis run."""
        if not self.connected:
            return {
                "success": False,
                "message": "Not connected.",
            }

        col = self._db["analysis_runs"]

        doc = dict(summary)
        doc["_run_id"] = run_id
        doc["timestamp"] = datetime.datetime.utcnow()

        doc = make_mongo_document_safe(doc)
        col.insert_one(doc)

        return {
            "success": True,
            "collection": "analysis_runs",
        }

    # ------------------------------------------------------
    # Query Helpers
    # ------------------------------------------------------
    def get_recent_runs(self, limit: int = 5) -> list:
        if not self.connected:
            return []

        try:
            col = self._db["analysis_runs"]

            docs = list(
                col.find({}, {"_id": 0})
                .sort("timestamp", -1)
                .limit(limit)
            )

            return docs

        except Exception:
            return []

    def get_top_hotspots_from_db(self, limit: int = 10) -> list:
        if not self.connected:
            return []

        try:
            col = self._db["hotspots"]

            docs = list(
                col.find({}, {"_id": 0})
                .sort("hotspot_score", -1)
                .limit(limit)
            )

            return docs

        except Exception:
            return []

