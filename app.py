"""
SIGNALFUSE – Main Streamlit Application
Explainable Big Data Intelligence for Urban Anomaly Detection
"""
import os, uuid, datetime, json
import streamlit as st
import pandas as pd
import numpy as np
import plotly.express as px
import plotly.graph_objects as go
from signalfuse.spark_engine import run_spark_analysis
from dotenv import load_dotenv

load_dotenv()
PLOTLY_THEME = {
    "template": "plotly_dark"
}
# ── Page Config (MUST be first Streamlit call) ─────────────────────────────────
st.set_page_config(
    page_title="SIGNALFUSE",
    page_icon="🔮",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Internal Imports ───────────────────────────────────────────────────────────
from signalfuse.data_loader   import load_sample_data, load_uploaded_data, get_provenance
from signalfuse.cleaning      import clean_dataframe, get_time_features
from signalfuse.mapreduce     import run_all_jobs
from signalfuse.validation    import validate_mapreduce_results
from signalfuse.anomaly       import detect_anomalies
from signalfuse.hotspot       import rank_hotspots, SCORING_FORMULA
from signalfuse.mongodb       import MongoManager

# ── Theme CSS ─────────────────────────────────────────────────────────────────
st.markdown("""
<style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap');
    html, body, [class*="css"] { font-family: 'Inter', sans-serif; }
    .stApp { background: #0d1117; color: #e6edf3; }
    section[data-testid="stSidebar"] { background: #161b22; border-right: 1px solid #30363d; }
    .metric-card {
        background: #161b22; border: 1px solid #30363d; border-radius: 12px;
        padding: 18px 20px; text-align: center;
    }
    .metric-card .label { color: #8b949e; font-size: 12px; font-weight: 600;
        text-transform: uppercase; letter-spacing: 1px; margin-bottom: 6px; }
    .metric-card .value { color: #58a6ff; font-size: 28px; font-weight: 700; }
    .metric-card .sub { color: #8b949e; font-size: 11px; margin-top: 4px; }
    .section-header {
        color: #58a6ff; font-size: 22px; font-weight: 700;
        border-left: 4px solid #58a6ff; padding-left: 12px; margin: 20px 0 16px 0;
    }
    .pass-badge { background:#1a4731; color:#3fb950; padding:4px 12px;
        border-radius:20px; font-weight:700; font-size:13px; }
    .fail-badge { background:#4d1717; color:#f85149; padding:4px 12px;
        border-radius:20px; font-weight:700; font-size:13px; }
    .warn-badge { background:#3d2c00; color:#e3b341; padding:4px 12px;
        border-radius:20px; font-weight:700; font-size:13px; }
    .info-box { background:#161b22; border:1px solid #30363d; border-radius:8px;
        padding:14px; margin:10px 0; font-size:13px; color:#8b949e; }
    .anomaly-flag { background:#2d1b1b; border-left:4px solid #f85149;
        border-radius:6px; padding:12px 16px; margin:8px 0; }
    .normal-row { background:#1a2332; border-left:4px solid #3fb950;
        border-radius:6px; padding:12px 16px; margin:8px 0; }
    h1,h2,h3 { color: #e6edf3; }
    .stButton>button { background:#21262d; border:1px solid #30363d; color:#e6edf3;
        border-radius:8px; font-weight:600; }
    .stButton>button:hover { background:#30363d; border-color:#58a6ff; }
    div[data-testid="stMetric"] label { color: #8b949e !important; }
    div[data-testid="stMetric"] div { color: #58a6ff !important; }
</style>
""", unsafe_allow_html=True)

# Only 'template' is valid as a px constructor kwarg.
# paper_bgcolor / plot_bgcolor / font must go into update_layout().
PX_ARGS = dict(template="plotly_dark")
LAYOUT_ARGS = dict(
    paper_bgcolor="#0d1117",
    plot_bgcolor="#161b22",
    font=dict(family="Inter", color="#e6edf3"),
)

def _apply_theme(fig):
    """Apply dark-theme layout to any Plotly figure."""
    fig.update_layout(**LAYOUT_ARGS)
    return fig


NAV_SECTIONS = [
    "🏠 Executive Overview",
    "📂 Data Explorer",
    "⚙️ MapReduce Lab",
    "🔥 Hotspot Intelligence",
    "🚨 Anomaly Detection",
    "🗄️ MongoDB Explorer",
    "⚡ Apache Spark Analytics",
    "📊 Insights & Reports",
]



# ══════════════════════════════════════════════════════════════════════════════
# Session State Initialisation
# ══════════════════════════════════════════════════════════════════════════════

def init_state():
    defaults = {
        "raw_df":        None,
        "clean_df":      None,
        "quality_report": None,
        "mr_jobs":       None,
        "validation":    None,
        "hotspots_df":   None,
        "anomalies_df":  None,
        "mongo_mgr":     None,
        "mongo_status":  None,
        "run_id":        str(uuid.uuid4())[:8],
        "data_source":   "sample",
    }
    for k, v in defaults.items():
        if k not in st.session_state:
            st.session_state[k] = v

init_state()


# ══════════════════════════════════════════════════════════════════════════════
# Helper: Load & Process Data
# ══════════════════════════════════════════════════════════════════════════════

@st.cache_data(show_spinner=False)
def cached_clean(df_hash, df: pd.DataFrame):
    return clean_dataframe(df)

def load_and_process(df: pd.DataFrame, source: str):
    with st.spinner("Cleaning and processing data…"):
        clean_df, quality_report = clean_dataframe(df)
        clean_df = get_time_features(clean_df)
    st.session_state.raw_df        = df
    st.session_state.clean_df      = clean_df
    st.session_state.quality_report = quality_report
    st.session_state.mr_jobs       = None
    st.session_state.validation    = None
    st.session_state.hotspots_df   = None
    st.session_state.anomalies_df  = None
    st.session_state.data_source   = source
    st.session_state.run_id        = str(uuid.uuid4())[:8]

def ensure_data_loaded():
    if st.session_state.clean_df is None:
        with st.spinner("Loading bundled synthetic dataset…"):
            raw = load_sample_data()
        load_and_process(raw, "sample")

def ensure_mr_run():
    if st.session_state.mr_jobs is None and st.session_state.clean_df is not None:
        with st.spinner("Running MapReduce jobs…"):
            records = st.session_state.clean_df.to_dict("records")
            st.session_state.mr_jobs = run_all_jobs(records)
            st.session_state.validation = validate_mapreduce_results(
                st.session_state.clean_df, st.session_state.mr_jobs
            )

def ensure_hotspots():
    if st.session_state.hotspots_df is None and st.session_state.clean_df is not None:
        with st.spinner("Ranking hotspots…"):
            st.session_state.hotspots_df = rank_hotspots(st.session_state.clean_df)

def ensure_anomalies(threshold=2.0):
    if st.session_state.anomalies_df is None and st.session_state.clean_df is not None:
        with st.spinner("Detecting anomalies…"):
            st.session_state.anomalies_df = detect_anomalies(
                st.session_state.clean_df, threshold=threshold
            )


# ══════════════════════════════════════════════════════════════════════════════
# Sidebar Navigation
# ══════════════════════════════════════════════════════════════════════════════

with st.sidebar:
    st.markdown("## 🔮 SIGNALFUSE")
    st.markdown("<small>Explainable Big Data Intelligence<br>for Urban Anomaly Detection</small>",
                unsafe_allow_html=True)
    st.divider()
    nav = st.radio("Navigation", NAV_SECTIONS, label_visibility="collapsed")
    st.divider()

    if st.session_state.clean_df is not None:
        q = st.session_state.quality_report or {}
        score = q.get("quality_score", 0)
        color = "#3fb950" if score >= 80 else "#e3b341" if score >= 60 else "#f85149"
        st.markdown(f"""
        <div class="metric-card">
            <div class="label">Data Quality</div>
            <div class="value" style="color:{color}">{score}%</div>
            <div class="sub">{q.get('valid_records','—')} valid records</div>
        </div>""", unsafe_allow_html=True)

    st.divider()
    st.markdown("""
    <div class="info-box">
        ⚠️ <strong>Synthetic Data Notice</strong><br>
        The bundled dataset is <em>synthetically generated</em> for demonstration.<br>
        It does NOT represent real-world events.
    </div>""", unsafe_allow_html=True)


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 1 – Executive Overview
# ══════════════════════════════════════════════════════════════════════════════

if nav == "🏠 Executive Overview":
    ensure_data_loaded()
    ensure_mr_run()
    ensure_hotspots()

    st.markdown('<div class="section-header">Executive Overview</div>', unsafe_allow_html=True)

    df  = st.session_state.clean_df
    q   = st.session_state.quality_report or {}
    prov = get_provenance(st.session_state.raw_df)

    # Provenance banner
    st.markdown(f"""<div class="info-box">
        📁 <strong>Data Source:</strong> {prov['source']}<br>
        📝 <strong>Provenance:</strong> {prov['provenance']}<br>
        🗓️ <strong>Loaded at:</strong> {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
    </div>""", unsafe_allow_html=True)

    # KPI row
    c1, c2, c3, c4, c5 = st.columns(5)
    with c1:
        st.markdown(f"""<div class="metric-card">
            <div class="label">Total Records</div>
            <div class="value">{q.get('original_records', len(df)):,}</div>
            <div class="sub">Before cleaning</div></div>""", unsafe_allow_html=True)
    with c2:
        st.markdown(f"""<div class="metric-card">
            <div class="label">Valid Records</div>
            <div class="value" style="color:#3fb950">{len(df):,}</div>
            <div class="sub">After cleaning</div></div>""", unsafe_allow_html=True)
    with c3:
        n_loc = df["location"].nunique() if "location" in df else 0
        st.markdown(f"""<div class="metric-card">
            <div class="label">Locations</div>
            <div class="value">{n_loc}</div>
            <div class="sub">Unique areas</div></div>""", unsafe_allow_html=True)
    with c4:
        n_cat = df["category"].nunique() if "category" in df else 0
        st.markdown(f"""<div class="metric-card">
            <div class="label">Categories</div>
            <div class="value">{n_cat}</div>
            <div class="sub">Incident types</div></div>""", unsafe_allow_html=True)
    with c5:
        qs = q.get("quality_score", 0)
        color = "#3fb950" if qs >= 80 else "#e3b341" if qs >= 60 else "#f85149"
        st.markdown(f"""<div class="metric-card">
            <div class="label">Quality Score</div>
            <div class="value" style="color:{color}">{qs}%</div>
            <div class="sub">Composite metric</div></div>""", unsafe_allow_html=True)

    st.markdown("<br>", unsafe_allow_html=True)
    col_l, col_r = st.columns(2)

    with col_l:
        st.subheader("📍 Top Locations by Incident Count")
        loc_counts = df["location"].value_counts().head(10).reset_index()
        loc_counts.columns = ["Location", "Count"]
        fig = px.bar(loc_counts, x="Count", y="Location", orientation="h",
                     color="Count", color_continuous_scale="teal",
                     **PX_ARGS)
        _apply_theme(fig)
        fig.update_layout(showlegend=False, yaxis=dict(autorange="reversed"),
                          margin=dict(l=0, r=0, t=20, b=0), height=320)
        st.plotly_chart(fig, use_container_width=True)

    with col_r:
        st.subheader("📊 Incidents by Category")
        cat_counts = df["category"].value_counts().reset_index()
        cat_counts.columns = ["Category", "Count"]
        fig = px.pie(cat_counts, values="Count", names="Category",
                     color_discrete_sequence=px.colors.sequential.Teal,
                     **PX_ARGS)
        _apply_theme(fig)
        fig.update_layout(margin=dict(l=0, r=0, t=20, b=0), height=320)
        st.plotly_chart(fig, use_container_width=True)

    # Temporal trend
    if "month_year" in df.columns:
        st.subheader("📅 Monthly Incident Trend")
        monthly = df.groupby("month_year").size().reset_index(name="Count")
        monthly = monthly.sort_values("month_year")
        fig = px.area(monthly, x="month_year", y="Count",
                      color_discrete_sequence=["#58a6ff"],
                      **PLOTLY_THEME)
        fig.update_layout(margin=dict(l=0, r=0, t=20, b=0), height=260,
                          xaxis_title="Month", yaxis_title="Incidents")
        st.plotly_chart(fig, use_container_width=True)

    # Data quality indicators
    st.subheader("🔍 Data Quality Summary")
    qc1, qc2, qc3, qc4 = st.columns(4)
    qc1.metric("Duplicates Removed",    q.get("duplicates_removed", 0))
    qc2.metric("Invalid Dates",         q.get("invalid_dates", 0))
    qc3.metric("Rows Missing Core",     q.get("rows_dropped_missing_core", 0))
    qc4.metric("Rows w/ Any Missing",   q.get("rows_with_any_missing", 0))

    if q.get("missing_per_column"):
        with st.expander("Missing Values per Column"):
            st.json(q["missing_per_column"])

    # Key findings
    if st.session_state.hotspots_df is not None and not st.session_state.hotspots_df.empty:
        top = st.session_state.hotspots_df.iloc[0]
        st.info(f"🏆 **Top Hotspot:** {top['location']} with {top['total_incidents']:,} incidents "
                f"(score: {top['hotspot_score']:.3f})")

elif nav == "⚡ Apache Spark Analytics":
    st.markdown(
        '<div class="section-header">⚡ Apache Spark Analytics</div>',
        unsafe_allow_html=True
    )
    st.write("Process incident records using Apache Spark.")

    if st.button("🚀 Run Spark Analysis", key="run_spark_analysis"):
        with st.spinner("Spark is processing incident records..."):
            try:
                result = run_spark_analysis("data/sample_incidents.csv")
                df_spark = result["category_counts"].copy()
                df_spark["category"] = df_spark["category"].fillna("Unknown")

                c1, c2 = st.columns(2)
                c1.metric("Total Records", f"{result['total_records']:,}")
                c2.metric("Execution Time", f"{result['execution_time']} sec")

                st.subheader("📊 Incidents by Category")

                st.bar_chart(
    df_spark.set_index("category")["incident_count"]
)

                st.subheader("Detailed Results")
                st.dataframe(df_spark, use_container_width=True)

            except Exception as e:
                st.error(f"Spark analysis failed: {e}")



# ══════════════════════════════════════════════════════════════════════════════
# SECTION 2 – Data Explorer
# ══════════════════════════════════════════════════════════════════════════════

elif nav == "📂 Data Explorer":
    st.markdown('<div class="section-header">Data Explorer</div>', unsafe_allow_html=True)

    # Upload
    uploaded = st.file_uploader("Upload a civic incident CSV (optional)", type=["csv"])
    if uploaded:
        with st.spinner("Loading uploaded file…"):
            raw = load_uploaded_data(uploaded)
        load_and_process(raw, f"upload:{uploaded.name}")
        st.success(f"Loaded {len(raw):,} rows from {uploaded.name}")
    else:
        ensure_data_loaded()

    df  = st.session_state.clean_df
    q   = st.session_state.quality_report or {}

    st.markdown("---")
    st.subheader("🔍 Cleaning Summary")
    cc1, cc2, cc3, cc4, cc5 = st.columns(5)
    cc1.metric("Original",             q.get("original_records", "—"))
    cc2.metric("Duplicates Removed",   q.get("duplicates_removed", 0))
    cc3.metric("Invalid Dates",        q.get("invalid_dates", 0))
    cc4.metric("Dropped (missing core)", q.get("rows_dropped_missing_core", 0))
    cc5.metric("Valid Records",        q.get("valid_records", len(df)))

    if q.get("missing_per_column"):
        with st.expander("📋 Missing Values Detail"):
            miss_df = pd.DataFrame(
                [{"Column": k, "Missing Count": v, "Missing %": f"{v/max(q['original_records'],1)*100:.1f}%"}
                 for k, v in q["missing_per_column"].items()]
            )
            st.dataframe(miss_df, use_container_width=True, hide_index=True)

    st.markdown("---")
    st.subheader("🔎 Filter & Search")
    col_f1, col_f2, col_f3 = st.columns(3)
    with col_f1:
        locs = ["All"] + sorted(df["location"].dropna().unique().tolist()) if "location" in df else ["All"]
        sel_loc = st.selectbox("Location", locs)
    with col_f2:
        cats = ["All"] + sorted(df["category"].dropna().unique().tolist()) if "category" in df else ["All"]
        sel_cat = st.selectbox("Category", cats)
    with col_f3:
        search = st.text_input("Search description", "")

    filtered = df.copy()
    if sel_loc != "All":
        filtered = filtered[filtered["location"] == sel_loc]
    if sel_cat != "All":
        filtered = filtered[filtered["category"] == sel_cat]
    if search and "description" in filtered.columns:
        filtered = filtered[filtered["description"].str.contains(search, case=False, na=False)]

    st.caption(f"Showing **{len(filtered):,}** records")
    display_cols = [c for c in ["incident_id","date","location","category","subcategory",
                                "status","priority","description"] if c in filtered.columns]
    st.dataframe(filtered[display_cols].head(500), use_container_width=True, hide_index=True)

    # Download
    csv_bytes = filtered.to_csv(index=False).encode()
    st.download_button("⬇️ Download Filtered CSV", csv_bytes, "filtered_incidents.csv", "text/csv")


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 3 – MapReduce Lab
# ══════════════════════════════════════════════════════════════════════════════

elif nav == "⚙️ MapReduce Lab":
    st.markdown('<div class="section-header">MapReduce Lab</div>', unsafe_allow_html=True)

    ensure_data_loaded()

    st.markdown("""<div class="info-box">
        ℹ️ <strong>Implementation Note:</strong> This is a genuine single-machine MapReduce
        implementation using Python's standard library — no Pandas groupby disguise.
        Three explicit phases: <em>Mapper → Shuffle/Group → Reducer</em>.
        Execution statistics show actual measured timings.
    </div>""", unsafe_allow_html=True)

    if st.button("▶️ Run All MapReduce Jobs", type="primary"):
        st.session_state.mr_jobs    = None
        st.session_state.validation = None
        with st.spinner("Running 5 MapReduce jobs…"):
            records = st.session_state.clean_df.to_dict("records")
            st.session_state.mr_jobs = run_all_jobs(records)
            st.session_state.validation = validate_mapreduce_results(
                st.session_state.clean_df, st.session_state.mr_jobs
            )
        st.success("All jobs complete!")
    else:
        ensure_mr_run()

    if st.session_state.mr_jobs is None:
        st.info("Click **Run All MapReduce Jobs** to begin.")
        st.stop()

    jobs = st.session_state.mr_jobs

    # Job selector
    job_key = st.selectbox("Select a job to inspect",
        list(jobs.keys()),
        format_func=lambda k: jobs[k]["job_name"])

    job = jobs[job_key]

    # Execution statistics
    st.subheader("⏱️ Execution Statistics")
    s1, s2, s3, s4, s5 = st.columns(5)
    s1.metric("Input Records",  f"{job['input_records']:,}")
    s2.metric("Skipped",        f"{job['skipped_records']:,}")
    s3.metric("Mapper Pairs",   f"{job['mapper_pairs']:,}")
    s4.metric("Unique Keys",    f"{job['unique_keys']:,}")
    s5.metric("Total Time",     f"{job['timing']['total_seconds']*1000:.1f} ms")

    timing = job["timing"]
    tc1, tc2, tc3 = st.columns(3)
    tc1.metric("Map Phase",     f"{timing['map_seconds']*1000:.1f} ms")
    tc2.metric("Shuffle Phase", f"{timing['shuffle_seconds']*1000:.1f} ms")
    tc3.metric("Reduce Phase",  f"{timing['reduce_seconds']*1000:.1f} ms")

    # Phase outputs
    tab1, tab2, tab3, tab4 = st.tabs(
        ["📤 Mapper Output (sample)", "🔀 Shuffle/Group (sample)", "📥 Reducer Output", "✅ Validation"]
    )

    with tab1:
        st.markdown("**First 20 mapper (key, value) pairs:**")
        sample_pairs = job.get("sample_pairs", [])
        pairs_df = pd.DataFrame([{"Key": str(k), "Value": v} for k, v in sample_pairs])
        st.dataframe(pairs_df, use_container_width=True, hide_index=True)

    with tab2:
        st.markdown("**Grouped keys (first 5):**")
        for k, vs in job.get("grouped_sample", {}).items():
            st.code(f"Key: {k!r}\nValues: {vs[:10]}{'...' if len(vs)>10 else ''}", language="python")

    with tab3:
        results = job.get("results", {})
        if results:
            if job_key in ("by_location", "by_category", "by_time_period"):
                res_df = pd.DataFrame(
                    [{"Key": str(k), "Count": v} for k, v in results.items()]
                ).sort_values("Count", ascending=False)
                st.dataframe(res_df, use_container_width=True, hide_index=True)

                fig = px.bar(res_df.head(15), x="Key", y="Count",
                             color="Count", color_continuous_scale="teal", **PLOTLY_THEME)
                fig.update_layout(margin=dict(l=0,r=0,t=20,b=0), height=300, showlegend=False)
                st.plotly_chart(fig, use_container_width=True)

            elif job_key == "location_category":
                res_df = pd.DataFrame(
                    [{"Location": k[0], "Category": k[1], "Count": v}
                     for k, v in results.items()]
                ).sort_values("Count", ascending=False)
                st.dataframe(res_df, use_container_width=True, hide_index=True)

                pivot = res_df.pivot_table(index="Location", columns="Category",
                                           values="Count", fill_value=0)
                fig = px.imshow(pivot, color_continuous_scale="teal", aspect="auto",
                                **PLOTLY_THEME)
                fig.update_layout(margin=dict(l=0,r=0,t=20,b=0))
                st.plotly_chart(fig, use_container_width=True)

            elif job_key == "location_priority":
                rows = []
                for loc, v in results.items():
                    if isinstance(v, dict):
                        row = {"Location": loc, "Total": v.get("total", 0)}
                        row.update(v.get("priority_breakdown", {}))
                        rows.append(row)
                if rows:
                    st.dataframe(pd.DataFrame(rows).sort_values("Total", ascending=False),
                                 use_container_width=True, hide_index=True)

    with tab4:
        val = st.session_state.validation or {}
        overall = val.get("overall", "N/A")
        badge = "pass-badge" if overall == "PASS" else "fail-badge"
        st.markdown(f'<span class="{badge}">Overall Validation: {overall}</span>',
                    unsafe_allow_html=True)
        st.markdown("<br>", unsafe_allow_html=True)
        for vkey in ["by_location", "by_category", "location_category"]:
            if vkey in val:
                vr = val[vkey]
                b = "pass-badge" if vr["status"] == "PASS" else "fail-badge"
                st.markdown(f'<span class="{b}">{vkey}: {vr["status"]}</span> &nbsp; '
                            f'Expected keys: {vr["expected_keys"]} | MR keys: {vr["mr_keys"]} | '
                            f'Max diff: {vr["max_diff"]}', unsafe_allow_html=True)
                if vr.get("mismatches"):
                    with st.expander(f"Mismatches ({len(vr['mismatches'])})"):
                        st.json(vr["mismatches"])


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 4 – Hotspot Intelligence
# ══════════════════════════════════════════════════════════════════════════════

elif nav == "🔥 Hotspot Intelligence":
    st.markdown('<div class="section-header">Hotspot Intelligence</div>', unsafe_allow_html=True)

    ensure_data_loaded()
    ensure_hotspots()

    hs = st.session_state.hotspots_df
    df = st.session_state.clean_df

    with st.expander("📐 Scoring Formula & Limitations"):
        st.code(SCORING_FORMULA, language="text")

    if hs is None or hs.empty:
        st.warning("No hotspot data available.")
        st.stop()

    # Top hotspot KPIs
    top3 = hs.head(3)
    cols = st.columns(3)
    medals = ["🥇", "🥈", "🥉"]
    for i, (col, (_, row)) in enumerate(zip(cols, top3.iterrows())):
        with col:
            st.markdown(f"""<div class="metric-card">
                <div class="label">{medals[i]} Rank {row['rank']}</div>
                <div class="value" style="font-size:18px">{row['location']}</div>
                <div class="sub">Score: {row['hotspot_score']:.3f} | Incidents: {row['total_incidents']:,}</div>
            </div>""", unsafe_allow_html=True)

    st.markdown("<br>", unsafe_allow_html=True)

    # Full ranked table
    st.subheader("📋 Full Hotspot Rankings")
    display_hs = hs[["rank","location","total_incidents","hotspot_score",
                      "recency_fraction","critical_fraction","top_category"]].copy()
    display_hs.columns = ["Rank","Location","Total Incidents","Score",
                          "Recency Frac.","Critical Frac.","Top Category"]
    st.dataframe(display_hs, use_container_width=True, hide_index=True)

    # Bar chart
    fig = px.bar(hs.head(15), x="hotspot_score", y="location", orientation="h",
                 color="hotspot_score", color_continuous_scale="Reds",
                 hover_data=["total_incidents","recency_fraction","critical_fraction"],
                 **PLOTLY_THEME)
    fig.update_layout(yaxis=dict(autorange="reversed"), showlegend=False,
                      margin=dict(l=0,r=0,t=20,b=0), height=400,
                      xaxis_title="Hotspot Score", yaxis_title="Location")
    st.plotly_chart(fig, use_container_width=True)

    # Map if coords available
    hs_coords = hs.dropna(subset=["latitude","longitude"])
    if not hs_coords.empty:
        st.subheader("🗺️ Geographic Hotspot Map")
        fig_map = px.scatter_mapbox(
            hs_coords, lat="latitude", lon="longitude",
            size="total_incidents", color="hotspot_score",
            hover_name="location",
            hover_data=["total_incidents","hotspot_score","top_category"],
            color_continuous_scale="Reds",
            size_max=30, zoom=10, mapbox_style="carto-darkmatter",
        )
        fig_map.update_layout(margin=dict(l=0,r=0,t=0,b=0), height=500,
                              paper_bgcolor="#0d1117")
        st.plotly_chart(fig_map, use_container_width=True)
    else:
        st.info("📍 Map not available — coordinate data missing or invalid.")

    # Category breakdown for selected location
    st.subheader("🔎 Inspect Location Evidence")
    sel = st.selectbox("Select Location", hs["location"].tolist())
    row = hs[hs["location"] == sel].iloc[0]
    st.markdown(f"""<div class="info-box">
        <strong>{sel}</strong><br>
        Total Incidents: <strong>{row['total_incidents']:,}</strong> &nbsp;|&nbsp;
        Score: <strong>{row['hotspot_score']:.4f}</strong> &nbsp;|&nbsp;
        Rank: <strong>#{row['rank']}</strong><br>
        Recency Fraction (last 90d): <strong>{row['recency_fraction']:.2%}</strong> &nbsp;|&nbsp;
        Critical Priority Fraction: <strong>{row['critical_fraction']:.2%}</strong><br>
        Top Category: <strong>{row['top_category']}</strong>
    </div>""", unsafe_allow_html=True)

    cat_bd = row.get("category_breakdown", {})
    if cat_bd:
        cat_fig = px.bar(
            pd.DataFrame(list(cat_bd.items()), columns=["Category","Count"]).sort_values("Count",ascending=False),
            x="Category", y="Count", color="Count", color_continuous_scale="teal",
            **PLOTLY_THEME
        )
        cat_fig.update_layout(showlegend=False, height=300,
                              margin=dict(l=0,r=0,t=20,b=0))
        st.plotly_chart(cat_fig, use_container_width=True)


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 5 – Anomaly Detection
# ══════════════════════════════════════════════════════════════════════════════

elif nav == "🚨 Anomaly Detection":
    st.markdown('<div class="section-header">Anomaly Detection</div>', unsafe_allow_html=True)

    ensure_data_loaded()

    st.markdown("""<div class="info-box">
        📐 <strong>Method:</strong> Z-score comparison against each location's own
        historical monthly baseline. Only applied when ≥2 months of history exist.
        This identifies <em>statistically unusual</em> patterns — NOT verified real-world emergencies.
    </div>""", unsafe_allow_html=True)

    threshold = st.slider("Z-score Threshold", min_value=1.0, max_value=4.0, value=2.0, step=0.1,
                          help="Higher = fewer, more extreme anomalies flagged")

    if st.button("🔍 Detect Anomalies", type="primary"):
        st.session_state.anomalies_df = None

    ensure_anomalies(threshold)

    anom = st.session_state.anomalies_df
    if anom is None or anom.empty:
        st.warning("No anomaly results available. Ensure data has date information.")
        st.stop()

    sufficient = anom[anom["data_sufficient"] == True]
    flagged    = sufficient[sufficient["is_anomaly"] == True]

    a1, a2, a3, a4 = st.columns(4)
    a1.metric("Locations Analysed",    len(anom))
    a2.metric("Sufficient Data",       len(sufficient))
    a3.metric("🚨 Anomalies Flagged",  len(flagged))
    a4.metric("Z-score Threshold",     f"±{threshold}")

    # Z-score chart
    if not sufficient.empty:
        suf_sorted = sufficient.sort_values("z_score", ascending=False, na_position="last")
        colors = ["#f85149" if v else "#3fb950"
                  for v in suf_sorted["is_anomaly"]]
        fig = go.Figure()
        fig.add_trace(go.Bar(
            y=suf_sorted["location"], x=suf_sorted["z_score"],
            orientation="h", marker_color=colors,
            text=[f"{v:.2f}" if v is not None else "N/A" for v in suf_sorted["z_score"]],
            textposition="outside",
        ))
        fig.add_vline(x=threshold,  line_dash="dash", line_color="#e3b341",
                      annotation_text=f"Threshold +{threshold}")
        fig.add_vline(x=-threshold, line_dash="dash", line_color="#e3b341",
                      annotation_text=f"Threshold -{threshold}")
        fig.update_layout(
            **PLOTLY_THEME, height=max(400, len(sufficient)*22),
            xaxis_title="Z-Score", yaxis_title="",
            margin=dict(l=0,r=60,t=20,b=0),
            yaxis=dict(autorange="reversed"), showlegend=False
        )
        st.plotly_chart(fig, use_container_width=True)

    # Flagged locations
    if not flagged.empty:
        st.subheader("🚨 Flagged Locations")
        for _, row in flagged.iterrows():
            z = row["z_score"]
            diff = row["difference"]
            st.markdown(f"""<div class="anomaly-flag">
                <strong>🔴 {row['location']}</strong> &nbsp;
                Z-score: <strong>{z:.2f}</strong> &nbsp;|&nbsp;
                Current: <strong>{row['current_count']}</strong> &nbsp;|&nbsp;
                Baseline: <strong>{row['baseline_mean']:.1f} ± {row['baseline_std']:.1f}</strong> &nbsp;|&nbsp;
                Difference: <strong>{diff:+.1f}</strong><br>
                <small>{row['explanation']}</small>
            </div>""", unsafe_allow_html=True)
    else:
        st.success(f"✅ No anomalies detected at threshold ±{threshold}.")

    # All results table
    with st.expander("📋 Full Anomaly Table"):
        show_cols = [c for c in ["location","current_count","baseline_mean","baseline_std",
                                  "z_score","is_anomaly","data_sufficient","explanation"] if c in anom.columns]
        st.dataframe(anom[show_cols], use_container_width=True, hide_index=True)


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 6 – MongoDB Explorer
# ══════════════════════════════════════════════════════════════════════════════

elif nav == "🗄️ MongoDB Explorer":
    st.markdown('<div class="section-header">MongoDB Explorer</div>', unsafe_allow_html=True)

    st.markdown("""<div class="info-box">
        🗄️ Configure MongoDB via the <code>MONGODB_URI</code> environment variable
        (see <code>.env.example</code>). Default: <code>mongodb://localhost:27017/</code><br>
        The rest of SIGNALFUSE works in <strong>demonstration mode</strong> if MongoDB is unavailable.
        Failed operations are never faked.
    </div>""", unsafe_allow_html=True)

    uri = st.text_input("MongoDB URI", value=os.getenv("MONGODB_URI", "mongodb://localhost:27017/"))

    col_a, col_b = st.columns([1, 3])
    with col_a:
        test_btn = st.button("🔌 Test Connection", type="primary")

    if test_btn:
        mgr = MongoManager(uri=uri)
        status = mgr.connect(timeout_ms=3000)
        st.session_state.mongo_mgr    = mgr
        st.session_state.mongo_status = status
        if status["connected"]:
            st.success(f"✅ {status['message']}")
        else:
            st.error(f"❌ {status['message']}")

    mgr    = st.session_state.mongo_mgr
    status = st.session_state.mongo_status

    if mgr and status:
        connected = status["connected"]

        st.subheader("📦 Collection Status")
        counts = mgr.get_collection_counts()
        ccs = st.columns(len(counts))
        for col, (name, cnt) in zip(ccs, counts.items()):
            val_str = f"{cnt:,}" if isinstance(cnt, int) else (cnt or "N/A")
            col.metric(name, val_str)

        if connected:
            ensure_data_loaded()
            ensure_mr_run()
            ensure_hotspots()

            st.subheader("💾 Save Analysis to MongoDB")
            save_btn = st.button("💾 Save All Results")

            if save_btn:
                run_id = st.session_state.run_id
                results_summary = []

                # Save incidents (sample: 200 rows to keep it fast)
                clean_df = st.session_state.clean_df
                if clean_df is not None:
                    sample = clean_df.head(200).to_dict("records")
                    r = mgr.save_incidents(sample, run_id)
                    results_summary.append(("raw_incidents", r))

                # Save MapReduce results
                if st.session_state.mr_jobs:
                    r = mgr.save_mapreduce_results(st.session_state.mr_jobs, run_id)
                    results_summary.append(("mapreduce_results", r))

                # Save hotspots
                if st.session_state.hotspots_df is not None and not st.session_state.hotspots_df.empty:
                    r = mgr.save_hotspots(st.session_state.hotspots_df, run_id)
                    results_summary.append(("hotspots", r))

                # Log run
                mgr.log_analysis_run({
                    "source":         st.session_state.data_source,
                    "valid_records":  len(clean_df) if clean_df is not None else 0,
                    "run_id":         run_id,
                }, run_id)

                for col_name, res in results_summary:
                    if res.get("success"):
                        st.success(f"✅ {col_name}: inserted={res.get('inserted',0)}, "
                                   f"skipped={res.get('skipped_duplicates',0)}")
                    else:
                        st.error(f"❌ {col_name}: {res.get('message','Unknown error')}")

            # Show recent runs
            st.subheader("📜 Recent Analysis Runs")
            runs = mgr.get_recent_runs(5)
            if runs:
                st.dataframe(pd.DataFrame(runs), use_container_width=True, hide_index=True)
            else:
                st.info("No runs stored yet.")

            # Show top hotspots from DB
            st.subheader("🔥 Top Hotspots from Database")
            db_hotspots = mgr.get_top_hotspots_from_db(10)
            if db_hotspots:
                st.dataframe(pd.DataFrame(db_hotspots), use_container_width=True, hide_index=True)
            else:
                st.info("No hotspot data in database yet.")
        else:
            st.warning("⚠️ MongoDB not connected. Database operations are unavailable. "
                       "All other features work in demonstration mode.")
    else:
        st.info("Click **Test Connection** to verify your MongoDB setup.")

    # Windows setup instructions
    with st.expander("🪟 Windows MongoDB Setup Instructions"):
        st.markdown("""
**Option A – MongoDB Community Server (local)**
1. Download from [mongodb.com/try/download/community](https://www.mongodb.com/try/download/community)
2. Install with default settings (installs as a Windows service)
3. MongoDB starts automatically on port `27017`
4. Connection string: `mongodb://localhost:27017/`

**Option B – MongoDB Atlas (cloud, free tier)**
1. Create account at [cloud.mongodb.com](https://cloud.mongodb.com)
2. Create a free M0 cluster
3. Whitelist your IP address
4. Copy the connection string (replace `<password>`)
5. Set `MONGODB_URI=mongodb+srv://...` in your `.env` file

**Verify connection:**
```
python -c "from pymongo import MongoClient; c = MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=2000); c.admin.command('ping'); print('OK')"
```
        """)


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 7 – Insights & Reports
# ══════════════════════════════════════════════════════════════════════════════

elif nav == "📊 Insights & Reports":
    st.markdown('<div class="section-header">Insights & Reports</div>', unsafe_allow_html=True)

    ensure_data_loaded()
    ensure_mr_run()
    ensure_hotspots()
    ensure_anomalies()

    df   = st.session_state.clean_df
    q    = st.session_state.quality_report or {}
    hs   = st.session_state.hotspots_df
    anom = st.session_state.anomalies_df
    val  = st.session_state.validation or {}

    # ── Auto-generated findings ──────────────────────────────────────────────
    st.subheader("💡 Automatically Generated Findings")
    findings = []

    if df is not None:
        n_loc = df["location"].nunique()
        n_cat = df["category"].nunique()
        top_loc = df["location"].value_counts().idxmax()
        top_loc_cnt = df["location"].value_counts().max()
        findings.append(
            f"📍 Dataset spans **{n_loc} locations** and **{n_cat} incident categories**. "
            f"**{top_loc}** has the highest volume with **{top_loc_cnt:,} incidents**."
        )

        top_cat = df["category"].value_counts().idxmax()
        top_cat_cnt = df["category"].value_counts().max()
        findings.append(
            f"🏷️ Most common incident type: **{top_cat}** ({top_cat_cnt:,} incidents, "
            f"{top_cat_cnt/len(df)*100:.1f}% of total)."
        )

        qs = q.get("quality_score", 0)
        level = "good" if qs >= 80 else "moderate" if qs >= 60 else "poor"
        findings.append(
            f"📊 Data quality score: **{qs}%** ({level}). "
            f"{q.get('duplicates_removed',0)} duplicates removed, "
            f"{q.get('invalid_dates',0)} invalid dates corrected."
        )

    if hs is not None and not hs.empty:
        top_hs = hs.iloc[0]
        findings.append(
            f"🔥 Top hotspot: **{top_hs['location']}** (score {top_hs['hotspot_score']:.3f}, "
            f"{top_hs['total_incidents']:,} total incidents). "
            f"This ranking is based on volume, recency, and priority — not a verified risk assessment."
        )

    if anom is not None and not anom.empty:
        flagged = anom[anom.get("is_anomaly", False) == True]
        if not flagged.empty:
            findings.append(
                f"🚨 **{len(flagged)} location(s)** show statistically unusual incident counts "
                f"compared to their historical baselines (z-score threshold: 2.0). "
                f"Top flagged: **{flagged.iloc[0]['location']}** (z={flagged.iloc[0]['z_score']:.2f})."
            )
        else:
            findings.append("✅ No anomalies detected at the default threshold of ±2.0.")

    if val.get("overall"):
        findings.append(
            f"⚙️ MapReduce validation: **{val['overall']}** — "
            "MapReduce results independently verified against Pandas aggregations."
        )

    for i, f in enumerate(findings, 1):
        st.markdown(f"**{i}.** {f}")

    st.markdown("---")

    # ── Analysis Summary Text ─────────────────────────────────────────────────
    st.subheader("📝 Analysis Summary")
    summary_lines = [
        f"SIGNALFUSE Analysis Summary",
        f"Generated: {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
        f"Run ID: {st.session_state.run_id}",
        "",
        f"Dataset: {get_provenance(st.session_state.raw_df)['source']}",
        f"Total records: {q.get('original_records','N/A')} | Valid: {q.get('valid_records','N/A')}",
        f"Quality score: {q.get('quality_score','N/A')}%",
        "",
    ]
    if findings:
        summary_lines.append("Key Findings:")
        for i, f in enumerate(findings, 1):
            # Strip markdown
            clean_f = f.replace("**","").replace("*","").replace("🔥","").replace("🚨","") \
                       .replace("✅","").replace("⚙️","").replace("📍","").replace("🏷️","") \
                       .replace("📊","")
            summary_lines.append(f"  {i}. {clean_f}")

    summary_text = "\n".join(summary_lines)
    st.text_area("Summary (copy or download)", summary_text, height=300)

    st.markdown("---")
    st.subheader("⬇️ Download Results")

    d1, d2, d3, d4 = st.columns(4)
    with d1:
        if df is not None:
            st.download_button("📥 Clean Data CSV", df.to_csv(index=False).encode(),
                               "clean_incidents.csv", "text/csv")
    with d2:
        if hs is not None and not hs.empty:
            dl_hs = hs[["rank","location","total_incidents","hotspot_score"]].copy()
            st.download_button("📥 Hotspots CSV", dl_hs.to_csv(index=False).encode(),
                               "hotspots.csv", "text/csv")
    with d3:
        if anom is not None and not anom.empty:
            dl_anom = anom[["location","current_count","baseline_mean","z_score","is_anomaly"]].copy()
            st.download_button("📥 Anomalies CSV", dl_anom.to_csv(index=False).encode(),
                               "anomalies.csv", "text/csv")
    with d4:
        st.download_button("📥 Summary TXT", summary_text.encode(),
                           "signalfuse_summary.txt", "text/plain")
