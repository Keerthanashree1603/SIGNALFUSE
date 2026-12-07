# 🔮 SIGNALFUSE
**Explainable Big Data Intelligence for Urban Anomaly Detection**

> ⚠️ **Synthetic Data Notice:** The bundled dataset is synthetically generated for demonstration only. It does **not** represent real-world events.

---

## 🚀 Quick Start

```bash
# 1. Install dependencies
python -m pip install -r requirements.txt

# 2. (Optional) Set MongoDB URI
copy .env.example .env
# Edit .env with your MongoDB connection string

# 3. Launch the application
python -m streamlit run app.py
```

Application opens at **http://localhost:8501**

---

## 🏗️ Project Structure

```
SIGNALFUSE/
├── app.py                     # Main Streamlit dashboard
├── requirements.txt           # Python dependencies
├── README.md                  # This file
├── .env.example               # Environment variable template
├── .gitignore
├── data/
│   └── sample_incidents.csv   # 3050 synthetic civic incident records
├── signalfuse/
│   ├── __init__.py
│   ├── data_generator.py      # Reproducible synthetic dataset generator
│   ├── data_loader.py         # CSV loading, column normalization
│   ├── cleaning.py            # Data cleaning, quality scoring
│   ├── mapreduce.py           # Genuine Python MapReduce implementation
│   ├── validation.py          # Independent MapReduce result verification
│   ├── anomaly.py             # Z-score anomaly detection
│   ├── hotspot.py             # Transparent hotspot ranking
│   └── mongodb.py             # PyMongo integration with graceful degradation
├── tests/
│   ├── __init__.py
│   ├── test_mapreduce.py      # MapReduce unit tests
│   └── test_anomaly.py        # Anomaly detection + MongoDB failure tests
└── reports/                   # Generated reports directory
```

---

## 🧠 Features

### 1. Explainable Intelligence
Every finding shows actual statistics and reasoning — no black-box scores.

### 2. Genuine MapReduce (5 Jobs)
- **Job 1:** Incidents by (Location × Category)
- **Job 2:** Incidents by Location
- **Job 3:** Incidents by Category
- **Job 4:** Incidents by Month-Year
- **Job 5:** Priority Summary by Location

Real mapper outputs, shuffle/group phase, and reducer outputs visible in the UI.
MapReduce results independently validated against Pandas aggregations.

### 3. MongoDB Integration
- Database: `signalfuse_db`
- Collections: `raw_incidents`, `mapreduce_results`, `hotspots`, `analysis_runs`
- Graceful degradation if MongoDB unavailable
- Duplicate prevention via upsert

### 4. Statistical Anomaly Detection
- Z-score based, per-location monthly baselines
- Requires ≥2 months of history (reports limitation otherwise)
- Adjustable threshold (1.0–4.0)
- Explains every flagged location

### 5. Hotspot Ranking
Transparent formula: `0.50×volume + 0.30×recency + 0.20×critical_priority`
- Documented limitations
- Geographic map (when coordinates available)

---

## 🗄️ MongoDB Setup (Windows)

### Option A: Local MongoDB
1. Download [MongoDB Community Server](https://www.mongodb.com/try/download/community)
2. Install with default settings (auto-starts as Windows service)
3. Connection: `mongodb://localhost:27017/`

### Option B: MongoDB Atlas (Cloud)
1. Sign up at [cloud.mongodb.com](https://cloud.mongodb.com)
2. Create free M0 cluster → whitelist IP → get connection string
3. Set in `.env`: `MONGODB_URI=mongodb+srv://user:pass@cluster.mongodb.net/`

### Verify:
```python
python -c "from pymongo import MongoClient; MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=2000).admin.command('ping'); print('MongoDB OK')"
```

---

## 🧪 Running Tests

```bash
cd SIGNALFUSE
python -m pytest tests/ -v
```

Expected: **25+ tests across MapReduce and Anomaly Detection modules**

---

## 📊 Dashboard Sections

| Section | Description |
|---------|-------------|
| 🏠 Executive Overview | KPIs, charts, quality summary |
| 📂 Data Explorer | Upload CSV, filter, search, download |
| ⚙️ MapReduce Lab | Mapper/shuffle/reducer outputs, validation |
| 🔥 Hotspot Intelligence | Ranked locations, map, evidence inspector |
| 🚨 Anomaly Detection | Z-score analysis, adjustable threshold |
| 🗄️ MongoDB Explorer | Connection, save, retrieve, Windows setup |
| 📊 Insights & Reports | Auto-generated findings, downloadable CSVs |

---

## ⚡ Technology Stack

| Technology | Purpose |
|-----------|---------|
| Python 3.10+ | Core language |
| Streamlit | Dashboard framework |
| Pandas / NumPy | Data manipulation |
| Plotly | Interactive visualizations |
| PyMongo | MongoDB client |
| python-dotenv | Environment configuration |
| pytest | Automated testing |

---

## ⚠️ Limitations

- MapReduce is single-machine (no Hadoop/Spark) — educational implementation
- Anomaly detection requires ≥2 months of data per location for meaningful results
- Hotspot scores are relative to the loaded dataset only
- Synthetic dataset does not represent real urban incidents

---

## 📄 License
MIT License — for academic/educational use.
