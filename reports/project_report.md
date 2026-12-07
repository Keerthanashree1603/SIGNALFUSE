# SIGNALFUSE – Project Report
## Explainable Big Data Intelligence for Urban Anomaly Detection

**Submitted by:** B.Tech Artificial Intelligence and Data Science (3rd Year)  
**Project Type:** Big Data Engineering & Analytics  
**Date:** October 2026  
**Technology Stack:** Python · Streamlit · Pandas · NumPy · Plotly · MongoDB · MapReduce

---

## Abstract

SIGNALFUSE is a professional urban data intelligence platform that analyzes civic incident records to identify high-frequency locations, temporal patterns, and statistically anomalous incident clusters. Unlike conventional analytics dashboards, SIGNALFUSE implements **Explainable Intelligence** — every finding includes the actual statistics, formulas, and reasoning behind it.

The system implements a genuine Python MapReduce engine (Mapper → Shuffle/Group → Reducer), explainable z-score anomaly detection, transparent hotspot ranking with a documented formula, and a MongoDB persistence layer with graceful degradation. All results are independently validated against Pandas aggregations for correctness.

> ⚠️ **Data Notice:** The bundled dataset is synthetically generated for demonstration purposes. It does not represent real-world civic incidents.

---

## 1. Problem Statement

Urban municipalities generate large volumes of civic incident reports (potholes, power outages, water leaks, flooding, etc.). Analyzing these records manually is impractical. Key challenges include:

- Identifying locations with disproportionately high incident counts
- Detecting temporal anomalies (unusual spikes in specific periods)
- Ensuring data quality (duplicates, missing values, malformed dates)
- Making analytical results **explainable** to non-technical stakeholders

**Research Gap:** Most existing civic analytics tools provide aggregate visualizations without exposing the statistical methodology, making findings difficult to verify or trust.

---

## 2. Objectives

1. Implement a functional **MapReduce** pipeline for aggregating civic incident data
2. Build an **explainable anomaly detection** module using z-score statistics
3. Create a **transparent hotspot ranking** system with a documented scoring formula
4. Integrate **MongoDB** for persistent storage of results and analysis runs
5. Develop a **professional Streamlit dashboard** with dark theme and interactive charts
6. Validate all MapReduce results independently against reference implementations
7. Ensure the system works correctly with synthetic data and supports real CSV uploads

---

## 3. System Architecture

```
┌─────────────────────────────────────────────────────┐
│                   SIGNALFUSE DASHBOARD               │
│                  (Streamlit · app.py)                │
└─────────┬────────┬────────┬──────────┬──────────────┘
          │        │        │          │
   ┌──────▼──┐ ┌───▼───┐ ┌──▼───┐ ┌───▼──────┐
   │Data     │ │MapRed.│ │Anomaly│ │Hotspot  │
   │Loader   │ │Engine │ │Detect.│ │Ranker   │
   │+Cleaning│ │       │ │       │ │         │
   └──────┬──┘ └───┬───┘ └──────┘ └─────────┘
          │        │
   ┌──────▼──┐ ┌───▼──────────┐
   │ CSV /   │ │  Validation  │
   │ Sample  │ │  (Pandas vs  │
   │ Data    │ │  MapReduce)  │
   └─────────┘ └──────┬───────┘
                       │
               ┌───────▼──────┐
               │   MongoDB    │
               │ signalfuse_db│
               └──────────────┘
```

### Data Flow

1. **Data Ingestion:** CSV file loaded (bundled or user-uploaded) → column normalization
2. **Data Cleaning:** Deduplication, missing value detection, date validation, quality scoring
3. **MapReduce:** 5 parallel aggregation jobs produce keyed result sets
4. **Validation:** Results compared against independent Pandas groupby computations
5. **Analysis:** Hotspot ranking and anomaly detection run on cleaned data
6. **Persistence:** Results stored in MongoDB (when available)
7. **Presentation:** Interactive Streamlit dashboard with 7 navigation sections

---

## 4. Dataset Description

### 4.1 Synthetic Demo Dataset

| Property | Value |
|----------|-------|
| Records | 3,050 (including ~50 injected duplicates) |
| Locations | 20 synthetic urban areas |
| Categories | 10 incident categories (e.g., Road Damage, Flooding) |
| Subcategories | 40 (4 per category) |
| Date Range | January 2023 – December 2024 |
| Format | CSV with 11 columns |
| Generator | `signalfuse/data_generator.py` (reproducible, seed=42) |

### 4.2 Dataset Columns

| Column | Type | Description |
|--------|------|-------------|
| `incident_id` | String | Unique identifier (INC-00001 format) |
| `date` | Date | Incident report date |
| `location` | String | Urban area name |
| `category` | String | Primary incident category |
| `subcategory` | String | Specific incident type |
| `status` | String | Open / In Progress / Resolved / Closed / Escalated |
| `priority` | String | Low / Medium / High / Critical |
| `latitude` | Float | Synthetic coordinate |
| `longitude` | Float | Synthetic coordinate |
| `description` | String | Labeled [SYNTHETIC] text |
| `reporter_id` | String | Anonymous reporter ID |

### 4.3 Intentional Quality Issues (for demonstration)

- ~3% records have missing/invalid dates
- ~2% records have missing location
- ~1% records have missing category
- ~5% records have missing coordinates
- ~50 exact duplicate rows (injected for deduplication testing)

### 4.4 Real Data Support

The application accepts any CSV with civic incident data. Column aliases are normalized automatically (e.g., `lat` → `latitude`, `area` → `location`, `type` → `category`).

---

## 5. MapReduce Methodology

### 5.1 Implementation

SIGNALFUSE implements a **genuine single-machine MapReduce** using Python's standard library (`collections.defaultdict`, `itertools`). This is clearly distinct from Pandas groupby operations.

**File:** `signalfuse/mapreduce.py`

#### PHASE 1: MAPPER

```python
def mapper(records, map_fn):
    pairs = []
    skipped = 0
    for rec in records:
        result = map_fn(rec)
        if result is None:
            skipped += 1
            continue
        pairs.append(result)
    return pairs, skipped
```

Each map function emits `(key, value)` pairs. Example for location×category:
```
Input:  {"location": "Downtown Core", "category": "Road Damage", ...}
Output: (("Downtown Core", "Road Damage"), 1)
```

#### PHASE 2: SHUFFLE / GROUPING

```python
def shuffle_and_group(pairs):
    grouped = defaultdict(list)
    for key, value in pairs:
        grouped[key].append(value)
    return dict(grouped)
```

Groups all values with identical keys:
```
{("Downtown Core", "Road Damage"): [1, 1, 1, ...], ...}
```

#### PHASE 3: REDUCER

```python
def reducer(grouped, reduce_fn):
    results = {}
    for key, values in grouped.items():
        results[key] = reduce_fn(key, values)
    return results
```

Aggregates each group: `sum([1,1,1,...]) = N`

### 5.2 Five MapReduce Jobs

| Job | Key | Value | Purpose |
|-----|-----|-------|---------|
| Job 1 | (location, category) | count | Cross-tabulation |
| Job 2 | location | count | Location ranking |
| Job 3 | category | count | Category analysis |
| Job 4 | YYYY-MM | count | Temporal trends |
| Job 5 | location | priority summary | Priority breakdown |

### 5.3 Independent Validation

For Jobs 1–3, results are independently computed using Pandas groupby and compared key-by-key. A **PASS/FAIL** status is displayed in the MapReduce Lab section.

### 5.4 Execution Statistics (Typical)

| Metric | Value |
|--------|-------|
| Input records | ~3,000 |
| Map phase | ~5 ms |
| Shuffle phase | ~2 ms |
| Reduce phase | ~1 ms |
| Total per job | ~10 ms |

---

## 6. MongoDB Integration

### 6.1 Database Design

**Database:** `signalfuse_db`

| Collection | Purpose | Key Fields |
|-----------|---------|-----------|
| `raw_incidents` | Incident records | incident_id, location, date, _run_id |
| `mapreduce_results` | Job outputs | job_name, top_results, timing, _run_id |
| `hotspots` | Hotspot rankings | location, hotspot_score, rank, _run_id |
| `analysis_runs` | Run metadata | timestamp, source, valid_records, _run_id |

### 6.2 Duplicate Prevention

Incidents are upserted using `update_one(filter, $setOnInsert, upsert=True)` keyed on `(incident_id, _run_id)`, preventing duplicate inserts during repeated analysis runs.

### 6.3 Graceful Degradation

If MongoDB is unavailable:
- Connection failure is clearly reported in the UI
- All other application features (MapReduce, Anomaly, Hotspots, Dashboard) remain fully functional
- No database operations are faked or simulated

---

## 7. Algorithms

### 7.1 Data Cleaning

```
Quality Score = 0.30 × completeness + 0.30 × dedup_ratio + 
                0.20 × date_validity + 0.20 × core_field_ratio
```

### 7.2 Hotspot Scoring

```
score = 0.50 × norm(volume) + 0.30 × norm(recency) + 0.20 × norm(critical_fraction)
```

Where:
- `volume` = total incident count
- `recency` = fraction of incidents in the last 90 days
- `critical_fraction` = fraction of High/Critical priority incidents
- `norm()` = min-max normalization within the dataset

**Limitation:** Score is relative to the current dataset only. Not a verified risk probability.

### 7.3 Anomaly Detection

For each location, compute monthly incident counts. Given historical months H₁, H₂, ..., Hₙ:

$$\mu = \frac{1}{n}\sum_{i=1}^{n} H_i \qquad \sigma = \sqrt{\frac{\sum(H_i - \mu)^2}{n-1}}$$

$$z = \frac{C - \mu}{\sigma}$$

Where C = current month count. Flag as anomaly if |z| > threshold (default 2.0).

**Safeguards:**
- Requires n ≥ 2 historical months (reports limitation if insufficient)
- Zero variance handled: flags if any deviation exists
- Current month excluded from baseline computation

---

## 8. Testing

### 8.1 Test Coverage

| Test Class | Tests | Purpose |
|-----------|-------|---------|
| `TestMapper` | 9 | Map function correctness, malformed input, empty input |
| `TestShuffle` | 4 | Grouping correctness, edge cases |
| `TestReducer` | 2 | Aggregation correctness |
| `TestFullPipeline` | 6 | End-to-end job execution |
| `TestIndependentValidation` | 2 | MapReduce vs Pandas comparison |
| `TestBaselines` | 4 | Historical baseline computation |
| `TestAnomalyDetection` | 7 | Detection logic, threshold sensitivity |
| `TestMongoDBFailure` | 3 | Graceful degradation |

**Total: 37 tests**

### 8.2 Test Results

```
37 passed in 1.69s
```

All 37 tests pass. No skipped tests.

---

## 9. Dashboard Sections

| Section | Key Features |
|---------|-------------|
| 🏠 Executive Overview | 5 KPI cards, top-location bar chart, category pie, monthly trend area chart, quality metrics |
| 📂 Data Explorer | CSV upload, multi-filter (location/category/search), paginated table, download |
| ⚙️ MapReduce Lab | 5-job selector, phase outputs (mapper/shuffle/reducer), heatmap, validation PASS/FAIL |
| 🔥 Hotspot Intelligence | Medal cards, ranked table, horizontal bar, Mapbox map, location evidence inspector |
| 🚨 Anomaly Detection | Adjustable slider, z-score bar chart with threshold lines, flagged location cards |
| 🗄️ MongoDB Explorer | URI input, connection test, collection counts, save, retrieve runs, Windows guide |
| 📊 Insights & Reports | Auto-generated text findings, summary download, 4 CSV downloads |

---

## 10. Limitations

1. **MapReduce scope:** Single-machine implementation; no distributed execution
2. **Anomaly detection data requirement:** Needs ≥2 months of history per location for meaningful z-scores
3. **Hotspot scores are relative:** Cannot be compared across different datasets
4. **Synthetic dataset:** Does not capture real geographic or temporal dependencies
5. **MongoDB:** Requires separate installation; not verified in environments without MongoDB

---

## 11. Future Enhancements

1. **Real-time ingestion:** Kafka/streaming data integration
2. **Spatial clustering:** DBSCAN or HDBSCAN for geographic hotspot detection
3. **Time series forecasting:** Prophet or ARIMA for incident count prediction
4. **Distributed MapReduce:** PySpark or Dask for large-scale datasets
5. **Causal analysis:** Statistical tests to identify contributing factors
6. **Alert system:** Email/SMS notifications for detected anomalies
7. **API layer:** REST API for programmatic access to analysis results

---

## 12. Conclusion

SIGNALFUSE demonstrates a complete Big Data engineering pipeline — from raw data ingestion through MapReduce aggregation, statistical anomaly detection, and professional visualization — with a unique emphasis on **explainability**. Every analytical result includes its supporting statistics, formula, and documented limitations.

Key achievements:
- ✅ **37 tests passing** (100% pass rate)
- ✅ **MapReduce validation PASS** (independently verified against Pandas)
- ✅ **Application launches** on `http://localhost:8501`
- ✅ **MongoDB integration** with graceful degradation
- ✅ **Professional dark-theme dashboard** with 7 navigation sections

---

## References

1. Dean, J., & Ghemawat, S. (2004). *MapReduce: Simplified Data Processing on Large Clusters*. OSDI'04.
2. Streamlit Documentation. https://docs.streamlit.io
3. MongoDB Documentation. https://www.mongodb.com/docs/
4. Pandas Documentation. https://pandas.pydata.org/docs/
5. Plotly Python Documentation. https://plotly.com/python/
6. Harris, C. R., et al. (2020). *Array programming with NumPy*. Nature, 585, 357–362.
7. PyMongo Documentation. https://pymongo.readthedocs.io/

---

*Report generated by SIGNALFUSE v1.0 — All statistics based on actual computed results from the synthetic demonstration dataset.*
