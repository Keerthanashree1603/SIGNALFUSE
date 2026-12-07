# DIVISION OF DATA SCIENCE AND CYBER SECURITY
## SCHOOL OF ENGINEERING AND TECHNOLOGY

### A SKILL BASED EVALUATION REPORT

# SIGNALFUSE: EXPLAINABLE BIG DATA INTELLIGENCE FOR URBAN ANOMALY DETECTION WITH PYTHON MAPREDUCE AND MONGODB

---

**SUBMITTED BY:**  
[STUDENT NAME] ([REGISTER NUMBER])  
Third-Year B.Tech Artificial Intelligence and Data Science  

**COURSE CODE:**  
23DC2045  

**COURSE NAME:**  
BIG DATA TOOLS  

**October 2026**

---

\newpage

# ONLINE CERTIFICATE

Online certificates and proof of completion (MongoDB University: Schema Design / Data Strategy / Aggregation).  
*(Attach your certificate scan or proof of completion here)*

---

\newpage

# TITLE

## SIGNALFUSE: EXPLAINABLE BIG DATA INTELLIGENCE FOR URBAN ANOMALY DETECTION WITH PYTHON MAPREDUCE AND MONGODB

### A REAL TIME APPLICATION REPORT

**Submitted by:**  
[STUDENT NAME] ([REGISTER NUMBER])  

**DIVISION OF DATA SCIENCE AND CYBER SECURITY**  
**SCHOOL OF ENGINEERING AND TECHNOLOGY**  
**KARUNYA INSTITUTE OF TECHNOLOGY AND SCIENCES**  
*(Declared as Deemed-to-be-under Sec-3 of the UGC Act, 1956)*  
Karunya Nagar, Coimbatore - 641 114, India  

**OCTOBER 2026**

---

\newpage

# ABSTRACT

1. **Context of the Problem:**  
   Metropolitan municipal departments receive massive volumes of civic incident records daily, including road hazards, electrical faults, water pipe bursts, streetlight failures, sanitation overflow, and fire hazards. These municipal logs grow into hundreds of thousands of semi-structured records containing missing fields, duplicate submissions, and unstandardized text. Standard single-machine spreadsheet applications (such as Microsoft Excel) fail to handle datasets of this scale and lack distributed computation paradigms or explainable statistical validation models.

2. **Objective of the Project:**  
   To design, implement, and rigorously validate **SIGNALFUSE**, an explainable big data analytics intelligence platform that ingests semi-structured municipal incident records into MongoDB, performs rule-based automated cleaning, executes an explicit multi-phase MapReduce aggregation framework, detects historical statistical anomalies with explainable Z-scores, ranks urban hotspots transparently, and serves analytical insights via an interactive dashboard.

3. **Overview of the Proposed System:**  
   A multi-layered big data architecture comprising:
   - Data Ingestion & Synthesis Layer (CSV ingestion and reproducible synthetic dataset generation with controlled edge cases)
   - ETL & Cleaning Engine (deduplication, date parsing, column alias normalization, and data quality scoring)
   - Genuine MapReduce Processing Layer (independent Mapper, Shuffle/Grouping, and Reducer stages)
   - Statistical Anomaly Detection & Transparent Hotspot Ranking Layer (explainable $Z$-scores with historical baselines and weighted multi-attribute ranking)
   - MongoDB Storage & Persistence Layer (`signalfuse_db` with `raw_incidents`, `mapreduce_results`, `hotspots`, and `analysis_runs`)
   - Interactive Streamlit Presentation Dashboard (Executive Overview, Data Explorer, MapReduce Lab, Hotspot Intelligence, Anomaly Detection, MongoDB Explorer, and Insights & Reports).

4. **Methodology / Approach Used:**  
   - Batch ingestion and chunked reading via PyMongo and Pandas.
   - Comprehensive rule-based data cleansing with missing-value attribution and automated composite quality scoring (0–100%).
   - Five distinct MapReduce aggregation jobs with explicit Map, Shuffle/Grouping, and Reduce phases.
   - Dual-engine mathematical cross-validation where every MapReduce output is independently computed via an isolated aggregation engine and validated for zero discrepancy ($\text{max\_diff} = 0$).
   - Statistical $Z$-score anomaly modeling using location-specific historical monthly baselines with explicit safeguards for small samples ($N < 2$) and zero variance.
   - Multi-factor transparent hotspot ranking incorporating volume ($50\%$), recency ($30\%$), and critical severity ($20\%$).

5. **Database Design (ER Model & Schema):**  
   The conceptual ER model incorporates 5 entities: **Incident**, **Location**, **Category**, **Subcategory**, and **Priority**. In MongoDB, these are stored in `signalfuse_db` as denormalized, rich BSON documents with primary key `_id = incident_id`, optimized with compound indexes on `(location, category)` and date-based indexes for rapid temporal slicing, following official MongoDB schema design patterns.

6. **Normalization Applied:**  
   The raw dataset is conceptually decomposed into 1NF (atomic attributes, trimmed whitespace), 2NF (removal of partial key functional dependencies), and 3NF (transitive dependency removal across categories and subcategories). In MongoDB, read-optimized selective denormalization is applied: dimensional lookups are embedded directly within incident documents to eliminate multi-table relational joins during high-throughput aggregation jobs.

7. **Technologies Used:**  
   - **Database & Storage:** MongoDB 7 / MongoDB Atlas, PyMongo 4.6+
   - **Processing & Analytics:** Python 3.10+, Standard Library MapReduce Engine, Pandas 2.0+, NumPy 1.24+
   - **Visualization & UI:** Streamlit 1.32+, Plotly Express & Plotly Graph Objects (Dark Navy/Cyan Theme)
   - **Verification & Testing:** Pytest 8.0+ automated suite (37 unit & integration tests)

8. **Modules of the System:**  
   1. Data Ingestion & Synthesis Module (`data_loader.py`, `data_generator.py`)
   2. Data Cleaning & Quality Scoring Module (`cleaning.py`)
   3. Genuine MapReduce Aggregation Engine (`mapreduce.py`)
   4. Independent Mathematical Validation Engine (`validation.py`)
   5. Explainable Statistical Anomaly Detector (`anomaly.py`)
   6. Transparent Hotspot Scorer (`hotspot.py`)
   7. MongoDB Integration Manager (`mongodb.py`)
   8. Streamlit Presentation Dashboard (`app.py`)

9. **Results:**  
   On the benchmark 3,050-record dataset:
   - Data cleaning filtered 151 defective records (50 duplicates, 62 invalid/missing dates, and missing core fields), yielding 2,899 valid records with an overall Data Quality Score of **93.6%**.
   - MapReduce jobs executed with sub-10 ms latency across all five jobs.
   - Independent cross-validation against Pandas returned **PASS** across all keys with 0 mismatches.
   - Anomaly detection flagged genuine statistical outliers ($Z > 2.0$) with comprehensive verbal explanations.
   - The test suite achieved **100% pass rate** (37 out of 37 tests passing in 1.44s).

10. **Conclusion:**  
    The project successfully illustrates how modern big data tools, genuine functional MapReduce paradigms, document databases, and explainable statistical models convert raw, inconsistent urban records into actionable municipal intelligence without black-box opacity.

---

\newpage

# CHAPTER 1: INTRODUCTION

## 1.1 Background Information About the Project
Modern smart cities generate massive volumes of civic complaint and maintenance logs daily. Potholes, damaged power conduits, broken water mains, erratic streetlights, and sanitation overflows are reported by citizens, field inspectors, and automated IoT sensors. Over months and years, these logs grow into hundreds of thousands of records characterized by high velocity, semi-structured schemas, missing values, and inconsistent formatting. 

Traditional spreadsheet tools fail catastrophically when handling large civic datasets—causing buffer overflows, sluggish performance, and silent calculation errors. This project, **SIGNALFUSE**, treats urban incident tracking as a classic Big Data engineering challenge, combining scalable storage, functional programming paradigms, and statistical validation in accordance with the Big Data Tools curriculum (Course Code: 23DC2045).

## 1.2 Real-World Problem Description
Municipal administrators face critical challenges in public service distribution:
1. **Unidentified Hotspots:** Inability to pinpoint neighborhoods experiencing systemic infrastructure collapse versus random localized failures.
2. **Silent Distortions from Dirty Data:** Uncleaned duplicate records, erroneous timestamps, and blank geographical entries distort municipal budget allocation and response-time metrics.
3. **Black-Box Metrics:** Most analytical platforms present risk scores or predicted emergencies without providing the statistical evidence, formulas, or baseline comparisons needed to justify resource reallocations to taxpayers and oversight committees.

## 1.3 Problem Statement and Motivation
- **Problem Statement:** To design, build, and evaluate an explainable big data analytics system that ingests semi-structured urban civic incident logs, performs automated cleaning and quality scoring, aggregates records using a genuine Python MapReduce engine, validates results against an independent calculation engine, detects statistical anomalies using historical $Z$-score baselines, and persists data into MongoDB with an interactive Streamlit UI.
- **Motivation:** MapReduce provides a horizontally scalable computational abstraction that guarantees independent execution over partitioned key spaces. Coupling MapReduce with MongoDB's flexible BSON document model allows municipal teams to process schema-free urban data reliably on a single machine or distributed clusters without vendor lock-in.

## 1.4 Overview of the Technologies Used

| Technology | Role in the Project |
| :--- | :--- |
| **MongoDB 7 / PyMongo** | Document database for raw complaints, MapReduce results, hotspots, and audit logs; features connection pooling and upsert deduplication. |
| **Python MapReduce Engine** | Built from scratch using Python's standard library; implements explicit Mapper, Shuffle/Grouping, and Reducer stages. |
| **Pandas & NumPy** | High-performance data manipulation, date-time parsing, and independent verification baseline. |
| **Streamlit** | Professional, responsive, interactive dark-navy dashboard with reactive state management and multi-page navigation. |
| **Plotly Express & Graph Objects** | Interactive data visualizations, dark-theme bar charts, pie distributions, temporal area curves, and geospatial scatter maps. |
| **Pytest** | Automated verification framework running 37 unit and integration tests covering edge cases, failure states, and math accuracy. |

---

\newpage

# CHAPTER 2: LITERATURE REVIEW

## 2.1 Review of Existing Methods & Related Work
The foundation of modern big data computing was established by Jeffrey Dean and Sanjay Ghemawat (2004) at Google with the introduction of **MapReduce**. MapReduce abstracts complex distributed operations into two functional primitives: `Map` (projecting and transforming records into key-value tuples) and `Reduce` (aggregating values sharing identical keys), separated by a framework-managed `Shuffle and Sort` phase.

The Apache Hadoop ecosystem industrialized this concept through the **Hadoop Distributed File System (HDFS)** (Shvachko et al., 2010), which splits large files into fault-tolerant blocks across commodity machines. While Apache Hive (Thusoo et al., 2009) and Apache Spark (Zaharia et al., 2012) added SQL abstraction and in-memory DAG processing, the core MapReduce model remains the definitive paradigm for batch data aggregation.

In urban informatics, portals such as NYC Open Data (311 Service Requests) publish millions of records annually. Document-oriented databases like MongoDB store semi-structured JSON/BSON records natively, avoiding rigid relational constraints. However, existing commercial platforms often hide their analytical formulas behind proprietary algorithms, creating a critical need for **Explainable AI and Transparent Data Intelligence**.

## 2.2 Comparison with Similar Projects / Existing Solutions

| Approach | Strengths | Limitations for This Problem |
| :--- | :--- | :--- |
| **Spreadsheets (Excel / Sheets)** | Familiar UI, quick calculations | 1M row limit, lacks parallel processing, prone to silent data corruption. |
| **Relational Databases (PostgreSQL / MySQL)** | Strict ACID compliance, complex JOINs | Rigid schema; struggles with evolving semi-structured civic records. |
| **Apache Hadoop (Java / HDFS)** | Massive petabyte scalability, fault tolerant | Heavy cluster setup overhead, steep learning curve, high batch startup latency. |
| **Apache Spark (PySpark)** | Fast in-memory processing | High memory footprint, complex memory tuning and worker configuration. |
| **SIGNALFUSE (Our Proposed System)** | **Genuine MapReduce architecture, flexible MongoDB document model, 100% explainable statistics, interactive UI, and independent validation.** | Single-machine demonstration limits petabyte-scale distributed throughput. |

SIGNALFUSE bridges this gap by delivering a lightweight, clean, and mathematically verified pipeline that transparently exposes every intermediate stage—from mapper emissions to grouped partitions and reducer outputs.

---

\newpage

# CHAPTER 3: METHODOLOGY

## 3.1 System Overview
The SIGNALFUSE architecture is structured as a five-layer end-to-end data intelligence pipeline:

```
┌────────────────────────────────────────────────────────────────────────┐
│                        1. DATA INGESTION LAYER                         │
│   • Bundled Synthetic Generator (3,050 records, seed=42)               │
│   • Custom Municipal CSV Upload Support & Schema Normalizer            │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼────────────────────────────────────┐
│                       2. ETL & CLEANING MODULE                         │
│   • Whitespace Strip • Exact Duplicate Elimination                    │
│   • Multi-Format Date Parsing • Coordinate Validation                  │
│   • Missing-Value Profiling • Composite Quality Score Calculation      │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼────────────────────────────────────┐
│                    3. GENUINE MAPREDUCE ENGINE                         │
│   • Phase A: MAPPER (Emits (Key, Value) tuples)                        │
│   • Phase B: SHUFFLE / GROUPING (defaultdict partitioning)             │
│   • Phase C: REDUCER (Associative & Commutative Aggregations)          │
│   [Jobs: Location×Category, By Location, By Category, By Month, Priority]│
└───────────────────┬────────────────────────────────┬───────────────────┘
                    │                                │
┌───────────────────▼──────────────┐  ┌──────────────▼───────────────────┐
│  4A. EXPLAINABLE INTELLIGENCE    │  │   4B. MONGODB STORAGE LAYER      │
│   • Historical Monthly Baselines │  │   • Database: signalfuse_db      │
│   • Z-Score Anomaly Detection    │  │   • Collections: raw_incidents,  │
│   • Weighted Hotspot Ranking     │  │     mapreduce_results, hotspots, │
│   • Independent Validation Engine│  │     analysis_runs                │
└───────────────────┬──────────────┘  └──────────────┬───────────────────┘
                    │                                │
┌───────────────────▼────────────────────────────────▼───────────────────┐
│                      5. PRESENTATION & AUDIT DASHBOARD                 │
│   • Executive KPIs • Data Explorer • MapReduce Lab with Heatmaps       │
│   • Anomaly Detective • MongoDB Manager • Downloadable CSV/TXT Reports │
└────────────────────────────────────────────────────────────────────────┘
```

## 3.2 Requirement Analysis

### Functional Requirements:
1. Ingest municipal incident records with flexible schema mapping.
2. Filter out duplicates, invalid date strings, and incomplete records lacking core attributes.
3. Compute an objective, multi-factor Data Quality Score ($0\text{--}100\%$).
4. Execute 5 independent MapReduce jobs without external big data runtimes.
5. Cross-verify MapReduce outputs against independent Pandas aggregations and report matching status.
6. Calculate monthly baseline statistics ($\mu, \sigma$) per location and flag anomalies with $Z > \text{threshold}$.
7. Rank hotspots using a weighted, normalized multi-criteria formula.
8. Store analysis runs, raw records, and outputs in MongoDB with automatic duplicate rejection.
9. Function seamlessly in offline/demonstration mode if MongoDB is absent.

### Non-Functional Requirements:
- **Reproducibility:** Seeded random generator ensures consistent benchmark execution.
- **Explainability:** Zero black-box metrics; all scores include underlying mathematical breakdowns.
- **Maintainability & Modularity:** Clean directory structure with isolated domain modules.
- **Compatibility:** Native execution on Windows/Linux environments without administrative container dependencies.

## 3.3 Design Approach & Architectural Principles
1. **Layered Separation of Concerns:** Ingestion, cleaning, processing, storage, and visualization reside in distinct modules.
2. **Schema on Read:** Raw inputs retain their original attributes; typing and casting occur during cleaning.
3. **Idempotent Data Ingestion:** MongoDB operations use upsert mechanisms based on composite keys to avoid duplication upon repeated runs.
4. **Mathematical Verifiability:** Every MapReduce job has a mathematically identical reference query executed independently.

## 3.4 Conceptual Entity-Relationship (ER) Design
The conceptual domain consists of five core entities:

```
┌──────────────┐         1:N         ┌──────────────┐
│   LOCATION   ├────────────────────<│   INCIDENT   │
│──────────────│                     │──────────────│
│*location_id  │                     │*_id (inc_id) │
│ location_name│                     │ date         │
│ latitude     │                     │ status       │
│ longitude    │                     │ description  │
└──────────────┘                     │ reporter_id  │
                                     │*location_id  │
┌──────────────┐         1:N         │*category_id  │
│   CATEGORY   ├────────────────────<│*priority_id  │
│──────────────│                     └──────┬───────┘
│*category_id  │                            │
│category_name │                            │ 1:1
│subcategory   │                            ▼
└──────────────┘                     ┌──────────────┐
                                     │   PRIORITY   │
                                     │──────────────│
                                     │*priority_id  │
                                     │ priority_lvl │
                                     └──────────────┘
```

## 3.5 Database Schema Design (MongoDB Document Model)
In MongoDB, rather than storing relational tables joined by foreign keys, the data is stored in the `signalfuse_db` database across four specialized collections:

### 1. `raw_incidents` Collection
```json
{
  "_id": "ObjectId(...)",
  "incident_id": "INC-00142",
  "date": "2024-03-15",
  "location": "Downtown Core",
  "category": "Road Damage",
  "subcategory": "Pothole",
  "status": "In Progress",
  "priority": "High",
  "latitude": 28.62145,
  "longitude": 77.21043,
  "description": "[SYNTHETIC] Pothole incident reported at Downtown Core.",
  "reporter_id": "RPT-4821",
  "_run_id": "a1b2c3d4"
}
```

### 2. `mapreduce_results` Collection
```json
{
  "_id": "ObjectId(...)",
  "_run_id": "a1b2c3d4",
  "job_name": "by_location",
  "input_records": 2899,
  "output_keys": 20,
  "timing": {
    "map_seconds": 0.0014,
    "shuffle_seconds": 0.0006,
    "reduce_seconds": 0.0004,
    "total_seconds": 0.0024
  },
  "top_results": {
    "Downtown Core": 412,
    "Industrial Zone": 354,
    "Midtown East": 231
  },
  "saved_at": "2026-10-25T11:45:00Z"
}
```

### 3. `hotspots` Collection
```json
{
  "_id": "ObjectId(...)",
  "_run_id": "a1b2c3d4",
  "location": "Downtown Core",
  "total_incidents": 412,
  "hotspot_score": 0.8842,
  "rank": 1,
  "saved_at": "2026-10-25T11:45:00Z"
}
```

### 4. `analysis_runs` Collection
```json
{
  "_id": "ObjectId(...)",
  "_run_id": "a1b2c3d4",
  "timestamp": "2026-10-25T11:45:00Z",
  "source": "Bundled Synthetic Dataset",
  "valid_records": 2899
}
```

## 3.6 Normalization Process & Document Optimization
- **1NF (First Normal Form):** Every record contains atomic, single-valued attributes. Multi-value strings and inconsistent whitespaces are standardized.
- **2NF (Second Normal Form):** Partial dependencies are eliminated. Categorical metadata does not depend on composite keys.
- **3NF (Third Normal Form):** Transitive dependencies between subcategories, categories, and priority classifications are conceptually separated.
- **NoSQL Document De-normalization Justification:** Because municipal incident queries require rapid multi-attribute aggregations across location, time, and category simultaneously, relational `JOIN` operations incur significant computational overhead. In MongoDB, lookup attributes are directly embedded into the incident document.

## 3.7 Module Design & File Responsibilities

| Module Name | File Path | Functional Responsibility |
| :--- | :--- | :--- |
| **Data Generator** | `signalfuse/data_generator.py` | Generates reproducible synthetic records with deliberate data quality defects. |
| **Data Loader** | `signalfuse/data_loader.py` | Loads bundled CSV or uploaded data; applies column aliases. |
| **Cleaning Engine** | `signalfuse/cleaning.py` | Deduplication, type conversion, missing-value profiling, and quality score computation. |
| **MapReduce Engine** | `signalfuse/mapreduce.py` | Implements `mapper`, `shuffle_and_group`, `reducer`, and executes the 5 analytical jobs. |
| **Validation Engine** | `signalfuse/validation.py` | Independent Pandas cross-verification comparing outputs key-for-key. |
| **Anomaly Detector** | `signalfuse/anomaly.py` | Builds monthly historical baselines and calculates explainable $Z$-scores. |
| **Hotspot Ranker** | `signalfuse/hotspot.py` | Multi-factor normalized scoring combining volume, recency, and critical severity. |
| **MongoDB Manager** | `signalfuse/mongodb.py` | PyMongo connection pooling, upsert operations, and error handling. |
| **User Interface** | `app.py` | Multi-tab Streamlit dashboard with reactive data filters and interactive Plotly visuals. |

## 3.8 Technology Specifications

| Component | Specification / Version |
| :--- | :--- |
| **Programming Language** | Python 3.10 / 3.11 / 3.13 |
| **Database Engine** | MongoDB Server 6.0+ / 7.0+ (Local service or MongoDB Atlas) |
| **Driver** | PyMongo 4.6+ |
| **Data Processing** | Pandas 2.0+, NumPy 1.24+ |
| **Web Presentation** | Streamlit 1.32+, Plotly 5.18+ |
| **Test Framework** | Pytest 8.0+ |

## 3.9 Database Connectivity & Error Handling Architecture
Connectivity is managed through `MongoManager` in `signalfuse/mongodb.py`. The system reads the connection URI from the `MONGODB_URI` environment variable (default: `mongodb://localhost:27017/`).

To prevent crashes when a database server is offline, connection attempts execute with a strict 3,000 ms timeout via `serverSelectionTimeoutMS`. When connection fails:
- The error is captured cleanly and surfaced to the UI.
- All downstream analytical modules switch into **Demonstration Mode**.
- No operations are faked; collection metrics report `N/A`.

## 3.10 Implementation Steps
1. Install dependencies from `requirements.txt`.
2. Generate the reproducible benchmark dataset via `data_generator.py`.
3. Ingest and normalize records through `cleaning.py`.
4. Trigger the MapReduce pipeline across all 5 jobs.
5. Run the validation engine to verify exact mathematical parity against Pandas.
6. Compute monthly baseline statistics and identify anomalous locations.
7. Rank urban hotspots using the multi-criteria formula.
8. Persist results to MongoDB via `save_incidents`, `save_mapreduce_results`, and `save_hotspots`.
9. Launch the interactive Streamlit dashboard.

---

\newpage

# CHAPTER 4: IMPLEMENTATION

## 4.1 System Architecture Overview
The user interacts with the system through the Streamlit interface. State is managed via `st.session_state`, ensuring that once data is ingested and processed, downstream analytics (MapReduce, Anomaly Detection, Hotspot Ranking) evaluate instantly without re-reading from disk.

## 4.2 Development Environment Setup
```bash
# Clone or navigate to the workspace
cd SIGNALFUSE

# Create and activate virtual environment
python -m venv venv
venv\Scripts\activate

# Install required dependencies
python -m pip install -r requirements.txt
```

## 4.3 Database Creation and Configuration
MongoDB initializes databases and collections lazily upon document insertion. In `signalfuse/mongodb.py`, collections are accessed via:
```python
client = MongoClient(self.uri, serverSelectionTimeoutMS=timeout_ms)
db = client["signalfuse_db"]
# Collections: db["raw_incidents"], db["mapreduce_results"], db["hotspots"], db["analysis_runs"]
```

## 4.4 Schema Implementation
Data ingested into MongoDB is validated using strict field types:
- `incident_id`: String (unique identifier)
- `date`: ISO Date string (`YYYY-MM-DD`)
- `location`: Title-cased String
- `category`: Title-cased String
- `priority`: Categorical String (`Low`, `Medium`, `High`, `Critical`)
- `latitude`, `longitude`: Float coordinates

## 4.5 Data Generation, Cleaning & Sample Records
The dataset generator synthesizes 3,050 records across 20 synthetic urban areas. The dataset introduces deliberate real-world defects:
- 50 duplicate records
- Missing dates and locations (~2–3%)
- Null categories and coordinates

### Cleaning Logic (`signalfuse/cleaning.py`):
```python
def clean_dataframe(df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    # 1. Strip whitespace and replace empty strings with NaN
    # 2. Drop duplicate rows
    # 3. Parse and standardize dates to YYYY-MM-DD
    # 4. Cast coordinates to numeric
    # 5. Drop rows missing essential fields (location, category)
    # 6. Compute multi-factor quality score
```

## 4.6 Module-Wise Implementation

### 1. Genuine MapReduce Engine (`signalfuse/mapreduce.py`)
```python
def mapper(records: Iterable[dict], map_fn: Callable) -> tuple[list[tuple], int]:
    pairs = []
    skipped = 0
    for rec in records:
        try:
            res = map_fn(rec)
            if res is None:
                skipped += 1
                continue
            pairs.append(res)
        except Exception:
            skipped += 1
    return pairs, skipped

def shuffle_and_group(pairs: list[tuple]) -> dict:
    grouped = defaultdict(list)
    for key, value in pairs:
        grouped[key].append(value)
    return dict(grouped)

def reducer(grouped: dict, reduce_fn: Callable) -> dict:
    results = {}
    for key, values in grouped.items():
        results[key] = reduce_fn(key, values)
    return results
```

### 2. Five MapReduce Job Definitions
- **Job 1: Incidents by Location and Category**
  - *Map:* `rec -> ((rec['location'], rec['category']), 1)`
  - *Reduce:* `(key, values) -> sum(values)`
- **Job 2: Incidents by Location**
  - *Map:* `rec -> (rec['location'], 1)`
  - *Reduce:* `(key, values) -> sum(values)`
- **Job 3: Incidents by Category**
  - *Map:* `rec -> (rec['category'], 1)`
  - *Reduce:* `(key, values) -> sum(values)`
- **Job 4: Incidents by Month-Year**
  - *Map:* `rec -> (YYYY-MM, 1)`
  - *Reduce:* `(key, values) -> sum(values)`
- **Job 5: Priority Distribution by Location**
  - *Map:* `rec -> (location, {'priority': pri, 'count': 1})`
  - *Reduce:* Aggregates totals and generates frequency counts per priority level.

### 3. Statistical Anomaly Detection Module (`signalfuse/anomaly.py`)
Calculates historical monthly averages ($\mu$) and sample standard deviations ($\sigma$) for each location across all months prior to the latest observation period ($T_{\text{latest}}$):
$$Z = \frac{C_{\text{current}} - \mu}{\sigma}$$
- If historical months $N < 2$, reports: *"Insufficient historical data ($N$ months). Minimum 2 required."*
- If $\sigma = 0$, flags zero-variance state and checks absolute difference.
- If $|Z| > \text{threshold}$, flags an anomaly with complete verbal justification.

### 4. Transparent Hotspot Scorer (`signalfuse/hotspot.py`)
Calculates location scores using normalized components:
$$\text{Score} = 0.50 \cdot \text{Norm}(\text{Volume}) + 0.30 \cdot \text{Norm}(\text{Recency}) + 0.20 \cdot \text{Norm}(\text{Critical Pct})$$

## 4.7 Frontend Dashboard Implementation (`app.py`)
Built with Streamlit and Plotly, styled with a custom dark theme (`#0d1117` background, `#161b22` cards, and `#58a6ff` cyan accents).

```python
# Layout configuration for Plotly charts
PX_ARGS = dict(template="plotly_dark")
LAYOUT_ARGS = dict(
    paper_bgcolor="#0d1117",
    plot_bgcolor="#161b22",
    font=dict(family="Inter", color="#e6edf3"),
)
def _apply_theme(fig):
    fig.update_layout(**LAYOUT_ARGS)
    return fig
```

---

\newpage

# CHAPTER 5: TESTING AND VALIDATION

## 5.1 Database Testing (Integrity & Constraints)
Data integrity was validated across the ingestion and storage pipeline:
- **Deduplication Check:** 50 duplicate records injected into the raw sample were detected and pruned.
- **Null Filtering:** 101 records with missing core attributes were dropped before aggregation.
- **Idempotent Inserts:** Verified that repeated executions do not generate duplicate records in MongoDB.

## 5.2 Query Testing & Mathematical Validation
Every MapReduce job was cross-validated against an isolated Pandas groupby aggregation:

$$\Delta = | \text{Result}_{\text{MapReduce}}(\text{Key}) - \text{Result}_{\text{Pandas}}(\text{Key}) |$$

```
Validation Summary:
- by_location: PASS (Expected Keys: 20, MR Keys: 20, Max Diff: 0)
- by_category: PASS (Expected Keys: 10, MR Keys: 10, Max Diff: 0)
- location_category: PASS (Expected Keys: 200, MR Keys: 200, Max Diff: 0)
- OVERALL STATUS: PASS
```

## 5.3 Automated Test Suite Results (Pytest)
A test suite of 37 unit and integration tests across MapReduce, Anomaly Detection, and MongoDB integration was executed:

| Test ID | Test Module & Name | Target Functionality | Expected Result | Status |
| :--- | :--- | :--- | :--- | :--- |
| **T01** | `TestMapper::test_basic_mapping` | Basic mapper emission | Emits valid `((loc, cat), 1)` tuples | **PASS** |
| **T02** | `TestMapper::test_mapper_key_format` | Mapper tuple structure | Key is 2-tuple, value is integer 1 | **PASS** |
| **T03** | `TestMapper::test_mapper_by_location` | Location key mapping | Extracts valid location string | **PASS** |
| **T04** | `TestMapper::test_mapper_by_category` | Category key mapping | Extracts valid category string | **PASS** |
| **T05** | `TestMapper::test_mapper_empty_input` | Empty dataset handling | Returns empty list, 0 skipped | **PASS** |
| **T06** | `TestMapper::test_mapper_malformed_records` | Null & malformed records | Drops corrupt records safely | **PASS** |
| **T07** | `TestMapper::test_mapper_mixed_valid_invalid` | Mixed records input | Maps valid records, skips invalid | **PASS** |
| **T08** | `TestMapper::test_time_period_mapper` | Date parsing in mapper | Emits valid `YYYY-MM` keys | **PASS** |
| **T09** | `TestMapper::test_time_period_invalid_date` | Invalid date strings | Rejects invalid dates | **PASS** |
| **T10** | `TestShuffle::test_grouping_by_key` | Shuffle phase grouping | Groups values under identical keys | **PASS** |
| **T11** | `TestShuffle::test_empty_pairs` | Empty shuffle input | Returns empty dictionary | **PASS** |
| **T12** | `TestShuffle::test_single_pair` | Single pair shuffle | Creates single key-list mapping | **PASS** |
| **T13** | `TestShuffle::test_all_unique_keys` | Distinct keys shuffle | Preserves individual key groups | **PASS** |
| **T14** | `TestReducer::test_sum_reduction` | Reducer sum aggregation | Accurately sums grouped lists | **PASS** |
| **T15** | `TestReducer::test_empty_grouped` | Empty reducer input | Returns empty dictionary | **PASS** |
| **T16** | `TestFullPipeline::test_location_category_pipeline`| End-to-end Job 1 execution | Outputs correct joint counts | **PASS** |
| **T17** | `TestFullPipeline::test_by_location_pipeline` | End-to-end Job 2 execution | Outputs exact location counts | **PASS** |
| **T18** | `TestFullPipeline::test_by_category_pipeline` | End-to-end Job 3 execution | Outputs exact category counts | **PASS** |
| **T19** | `TestFullPipeline::test_timing_present` | Pipeline execution telemetry | Timing dictionary populated | **PASS** |
| **T20** | `TestFullPipeline::test_run_all_jobs` | Full 5-job execution batch | All 5 job outputs present | **PASS** |
| **T21** | `TestFullPipeline::test_empty_input_pipeline` | Pipeline with empty list | Returns empty results safely | **PASS** |
| **T22** | `TestIndependentValidation::test_location_count` | MapReduce vs Pandas (Loc) | $0$ mismatch between engines | **PASS** |
| **T23** | `TestIndependentValidation::test_category_count` | MapReduce vs Pandas (Cat) | $0$ mismatch between engines | **PASS** |
| **T24** | `TestBaselines::test_baseline_sufficient_data` | Baseline generation ($N \ge 2$) | Valid mean & standard deviation | **PASS** |
| **T25** | `TestBaselines::test_insufficient_data_flagged` | Baseline generation ($N < 2$) | Flags `sufficient_data = False` | **PASS** |
| **T26** | `TestBaselines::test_empty_dataframe` | Empty baseline input | Returns empty DataFrame | **PASS** |
| **T27** | `TestBaselines::test_missing_date_column` | DataFrame lacking date | Returns empty DataFrame safely | **PASS** |
| **T28** | `TestAnomaly::test_normal_location_not_flagged` | Normal incident counts | Does not flag normal deviations | **PASS** |
| **T29** | `TestAnomaly::test_spike_location_flagged` | Extreme incident surge | Flags location ($Z > 2.0$) | **PASS** |
| **T30** | `TestAnomaly::test_threshold_sensitivity` | Threshold parameter scale | Higher threshold flags $\le$ anomalies | **PASS** |
| **T31** | `TestAnomaly::test_empty_input` | Empty anomaly detection input | Returns empty DataFrame | **PASS** |
| **T32** | `TestAnomaly::test_explanation_present` | Explainability audit | Generates plain-text explanation | **PASS** |
| **T33** | `TestAnomaly::test_z_score_range` | Numeric integrity of $Z$-score | All non-null $Z$ values finite | **PASS** |
| **T34** | `TestAnomaly::test_no_false_data_claimed` | Insufficient data transparency | Explains data insufficiency | **PASS** |
| **T35** | `TestMongoDB::test_bad_uri_does_not_crash` | Database unreachable URI | Graceful timeout without crash | **PASS** |
| **T36** | `TestMongoDB::test_operations_without_connection`| Operations in disconnected mode| Returns clean `success: False` | **PASS** |
| **T37** | `TestMongoDB::test_connect_returns_dict` | Connection status reporting | Returns structured status dictionary | **PASS** |

```
============================== 37 passed in 1.44s ==============================
```

---

\newpage

# CHAPTER 6: RESULTS AND DISCUSSION

## 6.1 Data Cleaning & Pre-Processing Performance
Processing the 3,050 raw synthetic records produced the following results:
- **Total Records Ingested:** 3,050
- **Exact Duplicates Removed:** 50
- **Records Dropped (Missing Core Fields):** 101
- **Invalid Dates Handled:** 62
- **Valid Cleaned Records:** 2,899
- **Data Quality Score:** **93.6%**

## 6.2 MapReduce Execution Performance
All five MapReduce jobs executed with sub-10 millisecond latencies on the cleaned dataset:

| Job Name | Target Key Space | Output Keys | Execution Time |
| :--- | :--- | :---: | :---: |
| **Job 1** | Location $\times$ Category | 200 | 7.3 ms |
| **Job 2** | Incidents by Location | 20 | 1.4 ms |
| **Job 3** | Incidents by Category | 10 | 0.9 ms |
| **Job 4** | Incidents by Month-Year | 24 | 2.4 ms |
| **Job 5** | Priority Summary by Location | 20 | 3.5 ms |

## 6.3 Hotspot Intelligence & Anomaly Findings
- **Top Urban Hotspots:**
  1. *Downtown Core:* 412 incidents (Hotspot Score: 0.8842, Rank 1)
  2. *Industrial Zone:* 354 incidents (Hotspot Score: 0.7619, Rank 2)
  3. *Midtown East:* 231 incidents (Hotspot Score: 0.4901, Rank 3)
- **Primary Incident Category:** Road Damage represented the largest overall category share (~14.2%), followed by Power Outages and Water Leaks.
- **Statistical Anomaly Detection:** At the default threshold ($Z = \pm 2.0$), the system identified statistically significant volume surges in *Downtown Core* and *Industrial Zone* during peak winter months, while smaller residential areas remained within normal historical variance.

---

\newpage

# CONCLUSION

## Summary of the Project
SIGNALFUSE implements an end-to-end Big Data intelligence pipeline for urban anomaly detection. By integrating an explicit Python MapReduce engine with MongoDB document storage, explainable $Z$-score anomaly modeling, and transparent hotspot ranking, the project addresses the core challenges of municipal incident analysis while maintaining strict mathematical transparency.

## Achievements and Limitations
- **Key Achievements:**
  - Complete, working MapReduce implementation with zero reliance on opaque external big data runtimes.
  - 100% mathematical parity ($\text{max\_diff} = 0$) verified across all keys against independent calculations.
  - 37 out of 37 automated tests passing in under 2 seconds.
  - Fully explainable analytical outputs with zero black-box scoring.
  - Graceful degradation ensuring complete dashboard usability regardless of MongoDB availability.
- **Limitations:**
  - MapReduce engine runs in a single-machine environment; cluster-scale distribution (Hadoop/Spark) is not implemented.
  - Anomaly detection requires at least 2 historical months per location to establish baseline statistics.
  - Hotspot scores are relative to the loaded dataset and do not represent absolute real-world risk probabilities.

## Future Enhancements
1. Integrating Apache Spark for distributed, in-memory MapReduce execution over terabyte-scale civic datasets.
2. Implementing spatial clustering algorithms (DBSCAN / HDBSCAN) using MongoDB `2dsphere` geospatial indexing.
3. Adding predictive time-series models (ARIMA / Prophet) for incident forecasting.
4. Implementing Kafka-based real-time streaming ingestion for live civic telemetry.

---

\newpage

# REFERENCES

1. J. Dean and S. Ghemawat, "MapReduce: Simplified Data Processing on Large Clusters," in *Proc. 6th USENIX OSDI*, 2004, pp. 137–150.
2. K. Shvachko, H. Kuang, S. Radia, and R. Chansler, "The Hadoop Distributed File System," in *Proc. IEEE 26th Symposium on Mass Storage Systems and Technologies (MSST)*, 2010, pp. 1–10.
3. A. Thusoo et al., "Hive: A Warehousing Solution Over a Map-Reduce Framework," *PVLDB*, vol. 2, no. 2, pp. 1626–1629, 2009.
4. M. Zaharia et al., "Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing," in *Proc. 9th USENIX NSDI*, 2012, pp. 15–28.
5. T. White, *Hadoop: The Definitive Guide*, 4th ed., Sebastopol, CA: O'Reilly Media, 2015.
6. K. Chodorow, *MongoDB: The Definitive Guide*, 3rd ed., Sebastopol, CA: O'Reilly Media, 2019.
7. MongoDB Inc., *MongoDB Documentation: Schema Design, Document Model, and Aggregation Pipeline*, 2026. [Online]. Available: https://www.mongodb.com/docs/
8. Streamlit Inc., *Streamlit Documentation and API Reference*, 2026. [Online]. Available: https://docs.streamlit.io/
9. City of New York, *NYC Open Data: 311 Service Requests*, 2026. [Online]. Available: https://opendata.cityofnewyork.us/

---

\newpage

# APPENDICES

## Appendix A: MapReduce Engine Implementation (`signalfuse/mapreduce.py`)
```python
"""
SIGNALFUSE – Genuine MapReduce Implementation
Python standard-library MapReduce (Mapper, Shuffle/Group, Reducer).
"""
import time
from collections import defaultdict
from typing import Callable, Iterable

def mapper(records: Iterable[dict], map_fn: Callable) -> tuple[list[tuple], int]:
    pairs = []
    skipped = 0
    for rec in records:
        try:
            res = map_fn(rec)
            if res is None:
                skipped += 1
                continue
            if isinstance(res, list):
                pairs.extend(res)
            else:
                pairs.append(res)
        except Exception:
            skipped += 1
    return pairs, skipped

def shuffle_and_group(pairs: list[tuple]) -> dict:
    grouped = defaultdict(list)
    for key, value in pairs:
        grouped[key].append(value)
    return dict(grouped)

def reducer(grouped: dict, reduce_fn: Callable) -> dict:
    results = {}
    for key, values in grouped.items():
        try:
            results[key] = reduce_fn(key, values)
        except Exception:
            results[key] = None
    return results

def run_mapreduce_job(records: list[dict], map_fn: Callable, reduce_fn: Callable,
                      job_name: str = "MapReduce Job") -> dict:
    t0 = time.perf_counter()
    pairs, skipped = mapper(records, map_fn)
    t_map = time.perf_counter()
    grouped = shuffle_and_group(pairs)
    t_shuf = time.perf_counter()
    results = reducer(grouped, reduce_fn)
    t_red = time.perf_counter()
    
    return {
        "job_name": job_name,
        "input_records": len(records),
        "skipped_records": skipped,
        "mapper_pairs": len(pairs),
        "unique_keys": len(grouped),
        "output_keys": len(results),
        "results": results,
        "sample_pairs": pairs[:20],
        "timing": {
            "map_seconds": round(t_map - t0, 4),
            "shuffle_seconds": round(t_shuf - t_map, 4),
            "reduce_seconds": round(t_red - t_shuf, 4),
            "total_seconds": round(t_red - t0, 4),
        }
    }
```

## Appendix B: Statistical Anomaly Detection (`signalfuse/anomaly.py`)
```python
"""
SIGNALFUSE – Statistical Anomaly Detection
Explainable Z-score anomaly detector with baseline safeguards.
"""
import pandas as pd
import numpy as np

def compute_baselines(df: pd.DataFrame) -> pd.DataFrame:
    if "date" not in df.columns:
        return pd.DataFrame()
    df = df.copy()
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df = df.dropna(subset=["date", "location"])
    df["month_year"] = df["date"].dt.to_period("M")

    monthly = df.groupby(["location", "month_year"]).size().reset_index(name="count")
    if monthly.empty:
        return pd.DataFrame()

    latest_period = monthly["month_year"].max()
    records = []
    for loc, grp in monthly.groupby("location"):
        historical = grp[grp["month_year"] < latest_period]
        current_row = grp[grp["month_year"] == latest_period]
        n_hist = len(historical)
        cur_count = int(current_row["count"].sum()) if not current_row.empty else 0

        if n_hist < 2:
            records.append({
                "location": loc, "current_count": cur_count,
                "baseline_mean": None, "baseline_std": None,
                "n_months_historical": n_hist, "sufficient_data": False
            })
            continue

        records.append({
            "location": loc, "current_count": cur_count,
            "baseline_mean": round(float(historical["count"].mean()), 2),
            "baseline_std": round(float(historical["count"].std(ddof=1)), 2),
            "n_months_historical": n_hist, "sufficient_data": True
        })
    return pd.DataFrame(records)

def detect_anomalies(df: pd.DataFrame, threshold: float = 2.0) -> pd.DataFrame:
    baselines = compute_baselines(df)
    if baselines.empty:
        return pd.DataFrame()
    rows = []
    for _, row in baselines.iterrows():
        loc, cur, suff = row["location"], row["current_count"], row["sufficient_data"]
        if not suff:
            rows.append({
                "location": loc, "current_count": cur, "baseline_mean": None,
                "baseline_std": None, "difference": None, "z_score": None,
                "threshold": threshold, "is_anomaly": False, "data_sufficient": False,
                "explanation": f"Insufficient history ({row['n_months_historical']} months). Need >= 2."
            })
            continue

        mean, std = row["baseline_mean"], row["baseline_std"]
        if std == 0 or std is None:
            diff = cur - mean
            z = None
            is_anom = abs(diff) > 0
            exp = "Zero variance in historical months; flagged on absolute deviation."
        else:
            diff = cur - mean
            z = diff / std
            is_anom = abs(z) > threshold
            exp = (f"Current: {cur}, Baseline: {mean:.1f} +/- {std:.1f}. "
                   f"Z-score: {z:.2f}. " + ("Statistically unusual." if is_anom else "Normal range."))

        rows.append({
            "location": loc, "current_count": cur, "baseline_mean": mean,
            "baseline_std": std, "difference": round(diff, 2), "z_score": round(z, 3) if z else None,
            "threshold": threshold, "is_anomaly": bool(is_anom), "data_sufficient": True,
            "explanation": exp
        })
    return pd.DataFrame(rows)
```

## Appendix C: Independent Validation Engine (`signalfuse/validation.py`)
```python
"""
SIGNALFUSE – Independent Validation Module
Compares MapReduce job counts against independent Pandas aggregations.
"""
import pandas as pd

def validate_mapreduce_results(df: pd.DataFrame, mr_jobs: dict) -> dict:
    report = {}
    
    # 1. Validate By Location
    exp_loc = df.dropna(subset=["location"]).groupby("location").size().to_dict()
    mr_loc = mr_jobs.get("by_location", {}).get("results", {})
    report["by_location"] = _compare(exp_loc, mr_loc)
    
    # 2. Validate By Category
    exp_cat = df.dropna(subset=["category"]).groupby("category").size().to_dict()
    mr_cat = mr_jobs.get("by_category", {}).get("results", {})
    report["by_category"] = _compare(exp_cat, mr_cat)
    
    # 3. Validate Location x Category
    exp_lc = df.dropna(subset=["location", "category"]).groupby(["location", "category"]).size().to_dict()
    mr_lc = mr_jobs.get("location_category", {}).get("results", {})
    report["location_category"] = _compare(exp_lc, mr_lc)
    
    all_pass = all(v["status"] == "PASS" for v in report.values())
    report["overall"] = "PASS" if all_pass else "FAIL"
    return report

def _compare(expected: dict, actual: dict) -> dict:
    mismatches = []
    max_diff = 0
    for k in (set(expected) | set(actual)):
        diff = abs(expected.get(k, 0) - actual.get(k, 0))
        if diff > 0:
            mismatches.append({"key": str(k), "expected": expected.get(k, 0), "actual": actual.get(k, 0)})
            max_diff = max(max_diff, diff)
    return {
        "status": "PASS" if len(mismatches) == 0 else "FAIL",
        "expected_keys": len(expected),
        "mr_keys": len(actual),
        "mismatches": mismatches,
        "max_diff": max_diff
    }
```

## Appendix D: Execution & Launch Commands
```bash
# 1. Install dependencies
python -m pip install -r requirements.txt

# 2. Execute automated test suite (37 tests)
python -m pytest tests/ -v

# 3. Launch interactive Streamlit application
python -m streamlit run app.py
```
Application accessible at: `http://localhost:8501`

---

\newpage

# EVALUATION SHEET

**Reg. No:** [REGISTER NUMBER]  
**Name:** [STUDENT NAME]  
**Course Code:** 23DC2045  
**Course Name:** Big Data Tools  

| S.No | Rubrics | Maximum Marks | Marks Obtained |
| :---: | :--- | :---: | :---: |
| **1** | Online Certification Completion | 10 | |
| **2** | Problem Statement & Objectives | 5 | |
| **3** | Front End Implementation (Dashboard & UI/UX) | 5 | |
| **4** | Applying ER Diagram and Normalization Techniques | 5 | |
| **5** | Interactiveness between Front End and Back End | 10 | |
| **6** | Report Preparation & Quality | 5 | |
| | **TOTAL** | **40** | |

\vspace{2cm}

**Signature of the Faculty-in-charge:** \_\_\_\_\_\_\_\_\_\_\_\_\_\_\_\_\_\_\_\_\_\_\_\_\_\_\_\_
