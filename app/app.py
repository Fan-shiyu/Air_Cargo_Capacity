from __future__ import annotations

from pathlib import Path
from typing import Dict, Optional

import pandas as pd
import plotly.express as px
import streamlit as st


PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUTPUT_DIR = PROJECT_ROOT / "output"


DATA_PATHS = {
    "flight_capacity_valid": OUTPUT_DIR / "flight_capacity_valid",
    "route_day_capacity": OUTPUT_DIR / "route_day_capacity",
    "route_capacity_summary": OUTPUT_DIR / "route_capacity_summary",
}

QUALITY_REPORT_PRIMARY_PATH = OUTPUT_DIR / "capacity_data_quality_report"
QUALITY_REPORT_FALLBACK_PATH = OUTPUT_DIR / "quality_report"


def format_number(value: float | int | None, decimals: int = 0) -> str:
    if value is None or pd.isna(value):
        return "N/A"
    return f"{value:,.{decimals}f}"


def format_route(origin: object, destination: object) -> str:
    origin_value = "Unknown" if pd.isna(origin) or origin in ("", None) else str(origin)
    destination_value = "Unknown" if pd.isna(destination) or destination in ("", None) else str(destination)
    return f"{origin_value} to {destination_value}"


def render_kpi_card(title: str, value: str, help_text: str) -> None:
    st.metric(title, value)
    st.caption(help_text)


@st.cache_data(show_spinner=False)
def dataframe_to_csv(df: pd.DataFrame) -> bytes:
    return df.to_csv(index=False).encode("utf-8")


def render_download_button(df: pd.DataFrame, file_name: str, label: str) -> None:
    if df.empty:
        return
    st.download_button(
        label=label,
        data=dataframe_to_csv(df),
        file_name=file_name,
        mime="text/csv",
    )


def read_parquet_if_exists(path: Path) -> Optional[pd.DataFrame]:
    if not path.exists():
        return None

    try:
        return pd.read_parquet(path)
    except Exception as exc:
        st.warning(f"Could not read `{path}`: {exc}")
        return None


def load_quality_report_with_fallback() -> tuple[pd.DataFrame, str, bool]:
    primary_df = read_parquet_if_exists(QUALITY_REPORT_PRIMARY_PATH)
    if primary_df is not None:
        return primary_df, "capacity_data_quality_report", True

    fallback_df = read_parquet_if_exists(QUALITY_REPORT_FALLBACK_PATH)
    if fallback_df is not None:
        return fallback_df, "quality_report", True

    return pd.DataFrame(), "capacity_data_quality_report", False


def prepare_flight_capacity(df: pd.DataFrame) -> pd.DataFrame:
    working_df = df.copy()

    for column_name in ["payload", "volume"]:
        if column_name in working_df.columns:
            working_df[column_name] = pd.to_numeric(working_df[column_name], errors="coerce")

    timestamp_columns = [
        "gate_departure_timestamp",
        "takeoff_timestamp",
        "landed_timestamp",
        "gate_arrival_timestamp",
    ]
    for column_name in timestamp_columns:
        if column_name in working_df.columns:
            working_df[column_name] = pd.to_datetime(working_df[column_name], errors="coerce")

    if "origin_iata" in working_df.columns and "destination_iata" in working_df.columns:
        working_df["route"] = working_df.apply(
            lambda row: format_route(row["origin_iata"], row["destination_iata"]),
            axis=1,
        )
    else:
        working_df["route"] = "Unknown to Unknown"

    if "takeoff_timestamp" in working_df.columns or "gate_departure_timestamp" in working_df.columns:
        takeoff_series = working_df["takeoff_timestamp"] if "takeoff_timestamp" in working_df.columns else pd.NaT
        gate_departure_series = (
            working_df["gate_departure_timestamp"] if "gate_departure_timestamp" in working_df.columns else pd.NaT
        )
        working_df["operating_date"] = pd.to_datetime(takeoff_series).fillna(pd.to_datetime(gate_departure_series))
        working_df["operating_date"] = pd.to_datetime(working_df["operating_date"], errors="coerce").dt.date

    return working_df


def prepare_route_summary(df: pd.DataFrame) -> pd.DataFrame:
    working_df = df.copy()

    numeric_columns = [
        "number_of_flights",
        "total_payload_capacity",
        "total_volume_capacity",
        "avg_payload_capacity_per_flight",
        "avg_volume_capacity_per_flight",
    ]
    for column_name in numeric_columns:
        if column_name in working_df.columns:
            working_df[column_name] = pd.to_numeric(working_df[column_name], errors="coerce")

    if "origin_iata" in working_df.columns and "destination_iata" in working_df.columns:
        working_df["route"] = working_df.apply(
            lambda row: format_route(row["origin_iata"], row["destination_iata"]),
            axis=1,
        )

    return working_df


def prepare_route_day_capacity(df: pd.DataFrame) -> pd.DataFrame:
    working_df = df.copy()

    if "date" in working_df.columns:
        working_df["date"] = pd.to_datetime(working_df["date"], errors="coerce")

    for column_name in ["number_of_flights", "total_payload_capacity", "total_volume_capacity"]:
        if column_name in working_df.columns:
            working_df[column_name] = pd.to_numeric(working_df[column_name], errors="coerce")

    if "origin_iata" in working_df.columns and "destination_iata" in working_df.columns:
        working_df["route"] = working_df.apply(
            lambda row: format_route(row["origin_iata"], row["destination_iata"]),
            axis=1,
        )

    return working_df


def derive_route_summary_from_flights(flight_capacity_valid: pd.DataFrame) -> pd.DataFrame:
    if flight_capacity_valid.empty:
        return pd.DataFrame()

    route_summary = (
        flight_capacity_valid.groupby(["origin_iata", "destination_iata"], dropna=False)
        .agg(
            number_of_flights=("flight_id", "nunique"),
            total_payload_capacity=("payload", "sum"),
            total_volume_capacity=("volume", "sum"),
            avg_payload_capacity_per_flight=("payload", "mean"),
            avg_volume_capacity_per_flight=("volume", "mean"),
        )
        .reset_index()
    )

    return prepare_route_summary(route_summary)


def derive_route_day_from_flights(flight_capacity_valid: pd.DataFrame) -> pd.DataFrame:
    if flight_capacity_valid.empty or "operating_date" not in flight_capacity_valid.columns:
        return pd.DataFrame()

    route_day = (
        flight_capacity_valid.dropna(subset=["operating_date"])
        .groupby(["operating_date", "origin_iata", "destination_iata"], dropna=False)
        .agg(
            number_of_flights=("flight_id", "nunique"),
            total_payload_capacity=("payload", "sum"),
            total_volume_capacity=("volume", "sum"),
        )
        .reset_index()
        .rename(columns={"operating_date": "date"})
    )

    return prepare_route_day_capacity(route_day)


@st.cache_data(show_spinner=False)
def load_data() -> Dict[str, Optional[pd.DataFrame]]:
    flight_capacity_valid = read_parquet_if_exists(DATA_PATHS["flight_capacity_valid"])
    route_day_capacity = read_parquet_if_exists(DATA_PATHS["route_day_capacity"])
    route_capacity_summary = read_parquet_if_exists(DATA_PATHS["route_capacity_summary"])
    quality_report, quality_report_source, quality_report_loaded = load_quality_report_with_fallback()

    if flight_capacity_valid is not None:
        flight_capacity_valid = prepare_flight_capacity(flight_capacity_valid)
    else:
        flight_capacity_valid = pd.DataFrame()

    if route_capacity_summary is not None:
        route_capacity_summary = prepare_route_summary(route_capacity_summary)
    elif not flight_capacity_valid.empty:
        route_capacity_summary = derive_route_summary_from_flights(flight_capacity_valid)
    else:
        route_capacity_summary = pd.DataFrame()

    if route_day_capacity is not None:
        route_day_capacity = prepare_route_day_capacity(route_day_capacity)
    elif not flight_capacity_valid.empty:
        route_day_capacity = derive_route_day_from_flights(flight_capacity_valid)
    else:
        route_day_capacity = pd.DataFrame()

    return {
        "flight_capacity_valid": flight_capacity_valid,
        "route_day_capacity": route_day_capacity,
        "route_capacity_summary": route_capacity_summary,
        "quality_report": quality_report,
        "capacity_data_quality_report": quality_report,
        "quality_report_source": quality_report_source,
        "quality_report_loaded": quality_report_loaded,
    }


def compute_kpis(flight_capacity_valid: pd.DataFrame) -> Dict[str, float | int]:
    if flight_capacity_valid.empty:
        return {
            "total_valid_flights": 0,
            "total_payload_capacity": 0.0,
            "total_volume_capacity": 0.0,
            "distinct_routes": 0,
            "distinct_aircraft_types": 0,
        }

    return {
        "total_valid_flights": int(flight_capacity_valid["flight_id"].nunique()),
        "total_payload_capacity": float(flight_capacity_valid["payload"].fillna(0).sum()),
        "total_volume_capacity": float(flight_capacity_valid["volume"].fillna(0).sum()),
        "distinct_routes": int(flight_capacity_valid["route"].nunique()),
        "distinct_aircraft_types": int(flight_capacity_valid["equipment"].dropna().nunique()),
    }


def render_overview(
    flight_capacity_valid: pd.DataFrame,
    route_capacity_summary: pd.DataFrame,
    quality_report: pd.DataFrame,
    capacity_data_quality_report: pd.DataFrame,
) -> None:
    st.title("Air Cargo Capacity Overview")
    st.caption("Interactive summary of theoretical cargo capacity across flights, routes, and aircraft types.")

    st.markdown(
        """
        This dashboard presents **theoretical cargo capacity** derived from historical flights and aircraft reference data.
        Capacity in this project means the **maximum payload weight** and **maximum cargo volume** an aircraft could carry,
        not the actual cargo loaded on the flight.

        The data shown here comes from a **subset of real-world flights**, so totals and route coverage should be interpreted
        as a sample of the network rather than a complete market view.
        """
    )

    kpis = compute_kpis(flight_capacity_valid)
    col1, col2, col3, col4, col5 = st.columns(5)
    with col1:
        render_kpi_card("Valid Flights", format_number(kpis["total_valid_flights"]), "Flights with matched aircraft capacity data.")
    with col2:
        render_kpi_card("Total Payload Capacity", format_number(kpis["total_payload_capacity"]), "Maximum theoretical cargo weight in kilograms.")
    with col3:
        render_kpi_card("Total Volume Capacity", format_number(kpis["total_volume_capacity"], decimals=2), "Maximum theoretical cargo space in cubic meters.")
    with col4:
        render_kpi_card("Distinct Routes", format_number(kpis["distinct_routes"]), "Unique airport pairs in the valid-flight dataset.")
    with col5:
        render_kpi_card("Aircraft Types", format_number(kpis["distinct_aircraft_types"]), "Distinct aircraft equipment codes contributing capacity.")

    with st.expander("Data Quality / Assumptions"):
        st.markdown(
            """
            - Capacity is based on aircraft reference payload and volume, not actual loaded cargo.
            - Flights without a matched aircraft type or missing capacity values may be excluded from valid capacity analysis.
            - Route analysis depends on available origin and destination airport information.
            - The dataset is a subset of the real world network, so missing routes and aircraft types are expected.
            """
        )

        if not capacity_data_quality_report.empty:
            st.dataframe(capacity_data_quality_report, use_container_width=True)
        elif not quality_report.empty:
            st.dataframe(quality_report, use_container_width=True)
        else:
            st.warning("No data quality report dataset was found. Expected `output/capacity_data_quality_report` or `output/quality_report`.")

    if not route_capacity_summary.empty:
        st.subheader("Top Route Snapshot")
        preview_df = (
            route_capacity_summary.sort_values("total_payload_capacity", ascending=False)
            .head(10)[["route", "number_of_flights", "total_payload_capacity", "total_volume_capacity"]]
        )
        render_download_button(preview_df, "top_route_snapshot.csv", "Download top route snapshot (CSV)")
        st.dataframe(preview_df, use_container_width=True)


def render_route_analysis(route_capacity_summary: pd.DataFrame) -> None:
    st.title("Route Capacity Analysis")
    st.caption("Compare airport pairs by payload capacity, volume capacity, and flight frequency.")

    if route_capacity_summary.empty:
        st.warning("Route summary data is not available.")
        return

    origin_options = sorted(route_capacity_summary["origin_iata"].dropna().astype(str).unique().tolist())
    destination_options = sorted(route_capacity_summary["destination_iata"].dropna().astype(str).unique().tolist())

    selected_origin = st.sidebar.selectbox("Origin airport", ["All"] + origin_options, key="route_origin")
    selected_destination = st.sidebar.selectbox(
        "Destination airport",
        ["All"] + destination_options,
        key="route_destination",
    )
    top_n = st.sidebar.selectbox("Top routes to show", [5, 10, 20], index=1, key="route_top_n")
    sort_metric = st.sidebar.selectbox(
        "Sort route table by",
        [
            "total_payload_capacity",
            "total_volume_capacity",
            "number_of_flights",
            "avg_payload_capacity_per_flight",
            "avg_volume_capacity_per_flight",
        ],
        index=0,
        key="route_sort_metric",
    )

    filtered_df = route_capacity_summary.copy()
    if selected_origin != "All":
        filtered_df = filtered_df[filtered_df["origin_iata"] == selected_origin]
    if selected_destination != "All":
        filtered_df = filtered_df[filtered_df["destination_iata"] == selected_destination]

    if filtered_df.empty:
        st.info("No routes match the selected filters.")
        return

    top_payload = filtered_df.nlargest(top_n, "total_payload_capacity")
    top_volume = filtered_df.nlargest(top_n, "total_volume_capacity")
    route_table_df = filtered_df.sort_values(sort_metric, ascending=False)

    col1, col2 = st.columns(2)
    with col1:
        st.subheader(f"Top {top_n} Airport Pairs by Payload Capacity")
        fig_payload = px.bar(
            top_payload,
            x="total_payload_capacity",
            y="route",
            orientation="h",
            labels={"total_payload_capacity": "Total payload capacity (kg)", "route": "Airport pair"},
        )
        fig_payload.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig_payload, use_container_width=True)
        st.caption("Shows the airport pairs with the highest total theoretical cargo weight capacity in the filtered selection.")

    with col2:
        st.subheader(f"Top {top_n} Airport Pairs by Volume Capacity")
        fig_volume = px.bar(
            top_volume,
            x="total_volume_capacity",
            y="route",
            orientation="h",
            labels={"total_volume_capacity": "Total volume capacity (m3)", "route": "Airport pair"},
        )
        fig_volume.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig_volume, use_container_width=True)
        st.caption("Shows the airport pairs with the highest total theoretical cargo volume capacity in the filtered selection.")

    st.subheader("Route Summary Table")
    display_columns = [
        "route",
        "number_of_flights",
        "total_payload_capacity",
        "total_volume_capacity",
        "avg_payload_capacity_per_flight",
        "avg_volume_capacity_per_flight",
    ]
    render_download_button(route_table_df[display_columns], "route_summary.csv", "Download route summary (CSV)")
    st.dataframe(route_table_df[display_columns], use_container_width=True)
    st.caption("Use this table to compare routes by traffic level and average capacity per flight.")


def render_time_trends(route_day_capacity: pd.DataFrame) -> None:
    st.title("Daily Capacity Trends")
    st.caption("Track how total capacity and flight volumes change over time.")

    if route_day_capacity.empty:
        st.warning("Daily route capacity data is not available.")
        return

    daily_df = (
        route_day_capacity.groupby("date", dropna=False)
        .agg(
            total_payload_capacity=("total_payload_capacity", "sum"),
            total_volume_capacity=("total_volume_capacity", "sum"),
            number_of_flights=("number_of_flights", "sum"),
        )
        .reset_index()
        .sort_values("date")
    )

    if daily_df.empty:
        st.info("No daily trend data is available.")
        return

    min_date = daily_df["date"].min()
    max_date = daily_df["date"].max()
    selected_date_range = st.sidebar.date_input(
        "Date range",
        value=(min_date.date(), max_date.date()) if pd.notna(min_date) and pd.notna(max_date) else (),
        min_value=min_date.date() if pd.notna(min_date) else None,
        max_value=max_date.date() if pd.notna(max_date) else None,
        key="trend_date_range",
    )

    if isinstance(selected_date_range, tuple) and len(selected_date_range) == 2:
        start_date, end_date = selected_date_range
        daily_df = daily_df[
            (daily_df["date"] >= pd.to_datetime(start_date))
            & (daily_df["date"] <= pd.to_datetime(end_date))
        ]

    if daily_df.empty:
        st.info("No daily trend data is available for the selected date range.")
        return

    st.subheader("Daily Payload Capacity")
    fig_payload = px.line(
        daily_df,
        x="date",
        y="total_payload_capacity",
        labels={"total_payload_capacity": "Daily payload capacity (kg)", "date": "Date"},
    )
    st.plotly_chart(fig_payload, use_container_width=True)
    st.caption("Shows the day-by-day movement in theoretical cargo weight capacity across all valid flights.")

    st.subheader("Daily Volume Capacity")
    fig_volume = px.line(
        daily_df,
        x="date",
        y="total_volume_capacity",
        labels={"total_volume_capacity": "Daily volume capacity (m3)", "date": "Date"},
    )
    st.plotly_chart(fig_volume, use_container_width=True)
    st.caption("Shows the day-by-day movement in theoretical cargo volume capacity across all valid flights.")

    st.subheader("Daily Flight Counts")
    fig_flights = px.bar(
        daily_df,
        x="date",
        y="number_of_flights",
        labels={"number_of_flights": "Daily valid flights", "date": "Date"},
    )
    st.plotly_chart(fig_flights, use_container_width=True)
    st.caption("Shows how many valid flights contributed to capacity totals on each day.")

    render_download_button(daily_df, "daily_capacity_trends.csv", "Download daily trends (CSV)")
    st.dataframe(daily_df, use_container_width=True)
    st.caption("This table is useful for discussing daily peaks, dips, and consistency in the sample period.")


def render_aircraft_analysis(flight_capacity_valid: pd.DataFrame) -> None:
    st.title("Aircraft Contribution Analysis")
    st.caption("Understand which aircraft types contribute the most capacity in the valid-flight dataset.")

    if flight_capacity_valid.empty:
        st.warning("Flight capacity data is not available.")
        return

    aircraft_df = (
        flight_capacity_valid.groupby(["equipment", "category"], dropna=False)
        .agg(
            number_of_flights=("flight_id", "nunique"),
            total_payload_capacity=("payload", "sum"),
            total_volume_capacity=("volume", "sum"),
        )
        .reset_index()
    )

    aircraft_df["equipment"] = aircraft_df["equipment"].fillna("Unknown")
    aircraft_df["category"] = aircraft_df["category"].fillna("Unknown")

    top_n = st.sidebar.selectbox("Top aircraft types to show", [5, 10, 20], index=1, key="aircraft_top_n")
    sort_metric = st.sidebar.selectbox(
        "Sort aircraft table by",
        ["total_payload_capacity", "total_volume_capacity", "number_of_flights"],
        index=0,
        key="aircraft_sort_metric",
    )

    top_payload = aircraft_df.nlargest(top_n, "total_payload_capacity")
    top_volume = aircraft_df.nlargest(top_n, "total_volume_capacity")
    aircraft_table_df = aircraft_df.sort_values(sort_metric, ascending=False)

    col1, col2 = st.columns(2)
    with col1:
        st.subheader(f"Top {top_n} Aircraft Types by Payload Capacity")
        fig_payload = px.bar(
            top_payload,
            x="total_payload_capacity",
            y="equipment",
            orientation="h",
            color="category",
            labels={"total_payload_capacity": "Total payload capacity (kg)", "equipment": "Aircraft type"},
        )
        fig_payload.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig_payload, use_container_width=True)
        st.caption("Highlights which aircraft types contribute the most theoretical cargo weight capacity.")

    with col2:
        st.subheader(f"Top {top_n} Aircraft Types by Volume Capacity")
        fig_volume = px.bar(
            top_volume,
            x="total_volume_capacity",
            y="equipment",
            orientation="h",
            color="category",
            labels={"total_volume_capacity": "Total volume capacity (m3)", "equipment": "Aircraft type"},
        )
        fig_volume.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig_volume, use_container_width=True)
        st.caption("Highlights which aircraft types contribute the most theoretical cargo volume capacity.")

    st.subheader("Aircraft Contribution Table")
    render_download_button(aircraft_table_df, "aircraft_contribution.csv", "Download aircraft contribution table (CSV)")
    st.dataframe(aircraft_table_df, use_container_width=True)
    st.caption("Use this table to compare aircraft mix, flight counts, and capacity contribution by type or category.")


def main() -> None:
    st.set_page_config(page_title="Cargo Capacity Dashboard", layout="wide")

    datasets = load_data()
    flight_capacity_valid = datasets["flight_capacity_valid"]
    route_day_capacity = datasets["route_day_capacity"]
    route_capacity_summary = datasets["route_capacity_summary"]
    quality_report = datasets["quality_report"]
    capacity_data_quality_report = datasets["capacity_data_quality_report"]
    quality_report_source = datasets["quality_report_source"]
    quality_report_loaded = datasets["quality_report_loaded"]

    st.sidebar.title("Navigation")
    page = st.sidebar.radio(
        "Go to",
        ["Overview", "Route Analysis", "Time Trends", "Aircraft Analysis"],
    )

    st.sidebar.markdown("### Data Sources")
    for dataset_name, path in DATA_PATHS.items():
        status = "Loaded" if path.exists() else "Missing"
        st.sidebar.caption(f"{dataset_name}: {status}")
    quality_status = "Loaded" if quality_report_loaded else "Missing"
    quality_label = f"{quality_report_source} (quality report)"
    st.sidebar.caption(f"{quality_label}: {quality_status}")

    if page == "Overview":
        render_overview(
            flight_capacity_valid,
            route_capacity_summary,
            quality_report,
            capacity_data_quality_report,
        )
    elif page == "Route Analysis":
        render_route_analysis(route_capacity_summary)
    elif page == "Time Trends":
        render_time_trends(route_day_capacity)
    elif page == "Aircraft Analysis":
        render_aircraft_analysis(flight_capacity_valid)


if __name__ == "__main__":
    main()
