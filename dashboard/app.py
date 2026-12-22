"""Step 6: AirSense Streamlit Dashboard.

Reads Delta Lake tables directly via `deltalake` (Rust-backed, no JVM needed)
so charts load fast on local machines.

Run from the project root:
    streamlit run dashboard/app.py
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import altair as alt
import pandas as pd
import streamlit as st
from deltalake import DeltaTable

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from ai_assistant import (
    DEFAULT_GUIDELINES_DIR,
    MAX_ROWS,
    answer_question,
    load_gold_into_duckdb,
    load_guideline_chunks,
)

CONFIG_PATH = PROJECT_ROOT / "config" / "cities.json"
LAST_RUN_PATH = PROJECT_ROOT / "data" / "pipeline_last_run.json"
IST = ZoneInfo("Asia/Kolkata")


def cpcb_pm25_category(value: float) -> str:
    """Map a PM2.5 value (ug/m3) to CPCB India 24-hour AQI category."""
    if value <= 30:
        return "Good"
    if value <= 60:
        return "Satisfactory"
    if value <= 90:
        return "Moderate"
    if value <= 120:
        return "Poor"
    if value <= 250:
        return "Very Poor"
    return "Severe"


@st.cache_data(ttl=300)
def load_config() -> dict[str, Any]:
    with CONFIG_PATH.open("r", encoding="utf-8") as f:
        return json.load(f)


@st.cache_data(ttl=60)
def read_delta_table(table_path: str) -> pd.DataFrame:
    """Load a local Delta table into a pandas DataFrame without starting Spark."""
    return DeltaTable(table_path).to_pandas(engine="datafusion")


@st.cache_data(ttl=60)
def load_last_run() -> dict[str, Any] | None:
    if not LAST_RUN_PATH.exists():
        return None
    return json.loads(LAST_RUN_PATH.read_text(encoding="utf-8"))


def format_ist_timestamp(iso_str: str | None) -> str:
    if not iso_str:
        return "Unavailable"
    dt = datetime.fromisoformat(iso_str).astimezone(IST)
    return dt.strftime("%Y-%m-%d %H:%M:%S IST")


def load_gold_dataset(config: dict[str, Any]) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, Any]]:
    """Join fact_air_quality with dimensions for dashboard analytics."""
    gold_base = PROJECT_ROOT / config["gold_base_path"]

    fact = read_delta_table(str(gold_base / "fact_air_quality"))
    dim_date = read_delta_table(str(gold_base / "dim_date"))
    dim_time = read_delta_table(str(gold_base / "dim_time"))
    dim_city = read_delta_table(str(gold_base / "dim_city"))
    dim_pollutant = read_delta_table(str(gold_base / "dim_pollutant"))

    joined = (
        fact.merge(dim_date[["date_key", "full_date", "is_weekend"]], on="date_key", how="left")
        .merge(dim_time[["time_key", "hour_of_day", "hour_label", "time_of_day"]], on="time_key", how="left")
        .merge(dim_city[["city_key", "city_name", "region"]], on="city_key", how="left")
        .merge(
            dim_pollutant[["pollutant_key", "pollutant_code", "pollutant_name", "unit"]],
            on="pollutant_key",
            how="left",
        )
    )
    joined["full_date"] = pd.to_datetime(joined["full_date"]).dt.date

    # Keep current SCD Type 2 priority separately so historical rows never duplicate.
    current_city = dim_city[dim_city["is_current"]].copy()

    bronze = read_delta_table(str(PROJECT_ROOT / config["bronze_table_path"]))
    silver = read_delta_table(str(PROJECT_ROOT / config["silver_table_path"]))
    quarantine = read_delta_table(str(PROJECT_ROOT / config["quarantine_table_path"]))

    last_run = load_last_run()
    silver_metrics: dict[str, Any] = {}
    if last_run:
        for step in last_run.get("steps", []):
            if step.get("step") == "silver_cleaning":
                silver_metrics = step.get("metrics") or {}

    quality_info = {
        "bronze_rows": len(bronze),
        "silver_rows": len(silver),
        "quarantine_rows": len(quarantine),
        "gold_fact_rows": len(fact),
        "duplicates_dropped": silver_metrics.get("duplicates_dropped", len(bronze) - len(silver) - len(quarantine)),
        "missing_hours": silver_metrics.get("missing_hours"),
        "quarantine_df": quarantine,
        "last_run": last_run,
        "fallback_refresh": pd.to_datetime(fact["gold_processed_time"], utc=True).max().isoformat()
        if not fact.empty
        else None,
    }
    return joined, current_city, quality_info


def render_ai_assistant_tab() -> None:
    """Render the guarded English-to-SQL + RAG chat box."""
    st.subheader("AirSense AI Assistant")
    st.write(
        "Ask questions in plain English about air quality across **Kolkata, Delhi, Mumbai, "
        "Bengaluru, and Chennai**, or about **WHO & CPCB** air quality standards."
    )
    st.caption(
        f"Read-only SELECT queries on Gold tables only (max {MAX_ROWS} rows) • "
        f"Every answer shows the SQL query and any cited guideline sources."
    )

    api_key_ready = bool(os.environ.get("GEMINI_API_KEY", "").strip())
    if not api_key_ready:
        st.warning(
            "**`GEMINI_API_KEY` is not set.** Export it in your environment or add it in "
            "Streamlit Cloud Secrets to enable live chat."
        )

    guideline_chunks = load_guideline_chunks(DEFAULT_GUIDELINES_DIR)
    if guideline_chunks:
        files = sorted({c["source_file"] for c in guideline_chunks})
        st.caption(f"Guideline sources indexed: {', '.join(files)} ({len(guideline_chunks)} chunks)")
    else:
        st.info(
            "No guideline documents found in `docs/guidelines/` yet. "
            "Add `.pdf`, `.md`, or `.txt` files there to enable cited answers."
        )

    if "ai_messages" not in st.session_state:
        st.session_state["ai_messages"] = []

    sample_questions = [
        "Which city had the highest average PM2.5?",
        "What is the worst hour of the day in Delhi?",
        "What is the WHO 24-hour guideline for PM2.5?",
        "What are the CPCB India AQI categories for PM2.5?",
    ]
    clicked_question = None
    if not st.session_state["ai_messages"]:
        st.markdown("**Try a question:**")
        cols = st.columns(2)
        for idx, sq in enumerate(sample_questions):
            if cols[idx % 2].button(sq, key=f"sample_q_{idx}", disabled=not api_key_ready):
                clicked_question = sq

    for msg in st.session_state["ai_messages"]:
        with st.chat_message(msg["role"]):
            st.markdown(msg["content"])
            if msg.get("sql"):
                with st.expander("SQL query used", expanded=True):
                    st.code(msg["sql"], language="sql")
            if msg.get("result_df") is not None:
                st.dataframe(msg["result_df"], hide_index=True, width="stretch")
            if msg.get("sources"):
                with st.expander("Guideline sources cited"):
                    for src in msg["sources"]:
                        st.markdown(
                            f"- **{src['source_file']}** ({src['location']}): {src['text']}"
                        )

    typed_prompt = st.chat_input(
        "Ask about air quality (e.g. 'Which city had the highest average PM2.5?')",
        disabled=not api_key_ready,
    )
    prompt = clicked_question or typed_prompt
    if prompt:
        st.session_state["ai_messages"].append({"role": "user", "content": prompt})
        with st.chat_message("user"):
            st.markdown(prompt)

        with st.chat_message("assistant"):
            with st.spinner("Generating SQL and checking guideline sources..."):
                try:
                    con = load_gold_into_duckdb()
                    try:
                        resp = answer_question(prompt, con=con)
                    finally:
                        con.close()
                except Exception as exc:
                    err_text = str(exc)
                    if "429" in err_text or "Too Many Requests" in err_text:
                        friendly = (
                            "Gemini free-tier rate limit reached right now. "
                            "Please wait a minute and try again."
                        )
                    else:
                        friendly = f"Could not complete that request: {err_text}"
                    resp = {
                        "answer": friendly,
                        "sql": None,
                        "result_df": None,
                        "sources": [],
                    }

            st.markdown(resp["answer"])
            if resp.get("sql"):
                with st.expander("SQL query used", expanded=True):
                    st.code(resp["sql"], language="sql")
            if resp.get("result_df") is not None:
                st.dataframe(resp["result_df"], hide_index=True, width="stretch")
            if resp.get("sources"):
                with st.expander("Guideline sources cited"):
                    for src in resp["sources"]:
                        st.markdown(
                            f"- **{src['source_file']}** ({src['location']}): {src['text']}"
                        )

        st.session_state["ai_messages"].append({
            "role": "assistant",
            "content": resp["answer"],
            "sql": resp.get("sql"),
            "result_df": resp.get("result_df"),
            "sources": resp.get("sources"),
        })


def main() -> None:
    st.set_page_config(
        page_title="AirSense — Air Quality Dashboard",
        page_icon="🌬️",
        layout="wide",
    )

    st.title("AirSense — Air Quality Analytics")
    st.info(
        "**Modelled Estimates Notice:** All readings shown here are **modelled air quality estimates** "
        "from the Open-Meteo Air Quality API (CAMS atmospheric model grid), **not** physical ground "
        "monitoring station readings."
    )

    tab_dashboard, tab_assistant = st.tabs(["Dashboard", "AI Assistant"])

    with tab_assistant:
        render_ai_assistant_tab()

    with tab_dashboard:
        render_dashboard_tab()


def render_dashboard_tab() -> None:

    config = load_config()
    try:
        df_all, current_city, quality = load_gold_dataset(config)
    except Exception as exc:
        st.error(
            f"Could not load Delta tables from `data/`. Run `python src/run_pipeline.py` first. "
            f"Details: {exc}"
        )
        return

    # Sidebar filters
    st.sidebar.header("Filters")
    all_cities = sorted(df_all["city_name"].dropna().unique().tolist())
    selected_cities = st.sidebar.multiselect(
        "Cities",
        options=all_cities,
        default=all_cities,
    )

    min_date = df_all["full_date"].min()
    max_date = df_all["full_date"].max()
    date_range = st.sidebar.date_input(
        "Date range (IST)",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
    )

    if st.sidebar.button("Refresh data"):
        st.cache_data.clear()
        st.rerun()

    if not selected_cities:
        st.warning("Select at least one city in the sidebar to view charts.")
        return

    if isinstance(date_range, tuple) and len(date_range) == 2:
        start_date, end_date = date_range
    else:
        start_date = end_date = date_range[0] if isinstance(date_range, tuple) else date_range

    filtered = df_all[
        df_all["city_name"].isin(selected_cities)
        & (df_all["full_date"] >= start_date)
        & (df_all["full_date"] <= end_date)
    ]
    pm25 = filtered[filtered["pollutant_code"] == "pm2_5"].copy()

    if pm25.empty:
        st.warning("No PM2.5 records match the selected city and date filters.")
        return

    # Refresh time + top KPIs
    last_run = quality["last_run"]
    refresh_iso = (
        last_run.get("finished_at_utc") if last_run else quality["fallback_refresh"]
    )
    run_status = last_run.get("status", "UNKNOWN") if last_run else "TABLE TIMESTAMP"

    daily_pm25 = (
        pm25.groupby(["full_date", "city_name"], as_index=False)
        .agg(
            daily_avg_pm25=("concentration_ugm3", "mean"),
            hourly_readings=("concentration_ugm3", "count"),
        )
        .sort_values(["city_name", "full_date"])
    )
    daily_pm25["rolling_7d_pm25"] = (
        daily_pm25.groupby("city_name")["daily_avg_pm25"]
        .transform(lambda s: s.rolling(7, min_periods=1).mean())
    )
    daily_pm25["plot_date"] = pd.to_datetime(daily_pm25["full_date"])

    city_avg = (
        daily_pm25.groupby("city_name", as_index=False)
        .agg(
            avg_pm25=("daily_avg_pm25", "mean"),
            peak_daily_pm25=("daily_avg_pm25", "max"),
            days_observed=("full_date", "count"),
            days_above_60=("daily_avg_pm25", lambda s: int((s > 60).sum())),
        )
    )
    city_avg["pct_above_60"] = (100.0 * city_avg["days_above_60"] / city_avg["days_observed"]).round(1)
    city_avg["category"] = city_avg["avg_pm25"].apply(cpcb_pm25_category)
    city_avg = city_avg.sort_values("avg_pm25", ascending=False).reset_index(drop=True)

    overall_avg = daily_pm25["daily_avg_pm25"].mean()
    worst_row = city_avg.iloc[0]

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Average PM2.5", f"{overall_avg:.1f} µg/m³", cpcb_pm25_category(overall_avg))
    k2.metric("Highest-Avg City", worst_row["city_name"], f"{worst_row['avg_pm25']:.1f} µg/m³")
    k3.metric("Days Selected", f"{daily_pm25['full_date'].nunique()}", f"{len(selected_cities)} cities")
    k4.metric("Last Refresh", format_ist_timestamp(refresh_iso), f"Status: {run_status}")

    st.caption(
        f"Showing modelled estimates from **{start_date}** to **{end_date}** (Asia/Kolkata). "
        f"Reference thresholds follow CPCB India 24-hour PM2.5 categories (Good ≤ 30, Satisfactory ≤ 60, Moderate ≤ 90 µg/m³)."
    )

    st.divider()

    # Section 1: PM2.5 Trends
    st.subheader("PM2.5 Trends")
    trend_mode = st.radio(
        "Series",
        options=["Daily average", "7-day rolling average"],
        horizontal=True,
    )
    y_col = "daily_avg_pm25" if trend_mode == "Daily average" else "rolling_7d_pm25"

    base_line = (
        alt.Chart(daily_pm25)
        .mark_line(strokeWidth=2)
        .encode(
            x=alt.X("plot_date:T", title="Date (IST)"),
            y=alt.Y(f"{y_col}:Q", title="PM2.5 (µg/m³)"),
            color=alt.Color("city_name:N", title="City"),
            tooltip=[
                alt.Tooltip("city_name:N", title="City"),
                alt.Tooltip("plot_date:T", title="Date"),
                alt.Tooltip(f"{y_col}:Q", title="PM2.5 (µg/m³)", format=".2f"),
                alt.Tooltip("hourly_readings:Q", title="Hours in day"),
            ],
        )
    )
    thresholds = pd.DataFrame(
        [
            {"level": 30, "label": "CPCB Good (30)"},
            {"level": 60, "label": "CPCB Satisfactory (60)"},
        ]
    )
    rules = (
        alt.Chart(thresholds)
        .mark_rule(strokeDash=[5, 5], color="gray", opacity=0.6)
        .encode(y="level:Q", tooltip=["label:N"])
    )
    st.altair_chart((base_line + rules).properties(height=360), width="stretch")

    st.divider()

    # Section 2: City Comparison
    st.subheader("City Comparison")
    col_left, col_right = st.columns([1, 1])

    with col_left:
        bar = (
            alt.Chart(city_avg)
            .mark_bar(cornerRadiusEnd=4)
            .encode(
                y=alt.Y("city_name:N", sort="-x", title=None),
                x=alt.X("avg_pm25:Q", title="Average PM2.5 (µg/m³)"),
                color=alt.Color("city_name:N", legend=None),
                tooltip=[
                    alt.Tooltip("city_name:N", title="City"),
                    alt.Tooltip("avg_pm25:Q", title="Avg PM2.5", format=".2f"),
                    alt.Tooltip("peak_daily_pm25:Q", title="Peak daily PM2.5", format=".2f"),
                    alt.Tooltip("pct_above_60:Q", title="% days > 60", format=".1f"),
                    alt.Tooltip("category:N", title="CPCB category"),
                ],
            )
        )
        labels = bar.mark_text(align="left", dx=5).encode(
            text=alt.Text("avg_pm25:Q", format=".1f")
        )
        st.altair_chart((bar + labels).properties(height=280), width="stretch")

    with col_right:
        other_means = (
            filtered.pivot_table(
                index="city_name",
                columns="pollutant_code",
                values="concentration_ugm3",
                aggfunc="mean",
            )
            .reset_index()
        )
        summary_table = (
            city_avg.merge(
                current_city[["city_name", "monitoring_priority"]],
                on="city_name",
                how="left",
            )
            .merge(other_means, on="city_name", how="left")
        )
        display_cols = [
            "city_name",
            "monitoring_priority",
            "avg_pm25",
            "peak_daily_pm25",
            "pct_above_60",
            "category",
        ]
        for extra in ("pm10", "no2", "o3"):
            if extra in summary_table.columns:
                display_cols.append(extra)
        summary_display = summary_table[display_cols].rename(
            columns={
                "city_name": "City",
                "monitoring_priority": "Priority (SCD2)",
                "avg_pm25": "Avg PM2.5",
                "peak_daily_pm25": "Peak Daily PM2.5",
                "pct_above_60": "% Days > 60",
                "category": "Category",
                "pm10": "Avg PM10",
                "no2": "Avg NO2",
                "o3": "Avg O3",
            }
        )
        for num_col in ("Avg PM2.5", "Peak Daily PM2.5", "Avg PM10", "Avg NO2", "Avg O3"):
            if num_col in summary_display.columns:
                summary_display[num_col] = summary_display[num_col].round(2)
        st.dataframe(summary_display, hide_index=True, width="stretch")

    # Secondary chart: hourly profile (IST)
    hourly_pm25 = (
        pm25.groupby(["city_name", "hour_of_day"], as_index=False)["concentration_ugm3"]
        .mean()
        .rename(columns={"concentration_ugm3": "avg_pm25"})
    )
    with st.expander("View average PM2.5 by hour of day (IST)"):
        hourly_chart = (
            alt.Chart(hourly_pm25)
            .mark_line(point=True)
            .encode(
                x=alt.X("hour_of_day:O", title="Hour of Day (IST)"),
                y=alt.Y("avg_pm25:Q", title="Avg PM2.5 (µg/m³)"),
                color=alt.Color("city_name:N", title="City"),
                tooltip=[
                    alt.Tooltip("city_name:N", title="City"),
                    alt.Tooltip("hour_of_day:O", title="Hour (IST)"),
                    alt.Tooltip("avg_pm25:Q", title="Avg PM2.5", format=".2f"),
                ],
            )
            .properties(height=280)
        )
        st.altair_chart(hourly_chart, width="stretch")

    st.divider()

    # Section 3: Data Quality Counts
    st.subheader("Data Quality & Pipeline Health")
    q1, q2, q3, q4, q5 = st.columns(5)
    q1.metric("Bronze Raw Rows", f"{quality['bronze_rows']:,}")
    q2.metric("Duplicates Dropped", f"{quality['duplicates_dropped']:,}")
    q3.metric("Silver Clean Rows", f"{quality['silver_rows']:,}")
    q4.metric("Quarantined Rows", f"{quality['quarantine_rows']:,}")
    missing_label = (
        f"{quality['missing_hours']:,}" if quality["missing_hours"] is not None else "N/A"
    )
    q5.metric("Missing Hours", missing_label)

    expected_gold = quality["silver_rows"] * 4
    reconciled = quality["gold_fact_rows"] == expected_gold
    st.caption(
        f"Gold fact table rows: **{quality['gold_fact_rows']:,}** "
        f"(expected `Silver × 4` = **{expected_gold:,}** — "
        f"{'matches' if reconciled else 'mismatch!'})"
    )

    quarantine_df = quality["quarantine_df"]
    if quarantine_df.empty:
        st.success("Quarantine table is empty — 0 rejected rows in the current dataset.")
    else:
        reason_counts = (
            quarantine_df.groupby("quarantine_reason", as_index=False)
            .size()
            .rename(columns={"size": "count"})
            .sort_values("count", ascending=False)
        )
        st.dataframe(reason_counts, hide_index=True, width="stretch")

    if last_run:
        with st.expander("Latest pipeline run timings"):
            steps_df = pd.DataFrame(
                [
                    {
                        "Step": s["step"],
                        "Status": s["status"],
                        "Duration (s)": s["duration_seconds"],
                    }
                    for s in last_run.get("steps", [])
                ]
            )
            st.caption(
                f"Run started: {format_ist_timestamp(last_run.get('started_at_utc'))} | "
                f"Finished: {format_ist_timestamp(last_run.get('finished_at_utc'))} | "
                f"Total duration: **{last_run.get('total_duration_seconds')}s**"
            )
            st.dataframe(steps_df, hide_index=True, width="stretch")


if __name__ == "__main__":
    main()
