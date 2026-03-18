# Air Cargo Capacity Data Pipeline & Dashboard
[![Streamlit App](https://img.shields.io/badge/Streamlit_App-Live-orange?logo=streamlit&logoColor=white)](https://aircargocapacity.streamlit.app/)

## Overview

This repository contains a complete submission for the Rotate data engineering case:

- `Question 1`: a PySpark pipeline that ingests, cleans, and models flight-event and aircraft-reference data into reusable Parquet tables
- `Question 2`: a PySpark capacity pipeline that estimates theoretical cargo capacity by flight, route, and day
- `Question 3`: a Streamlit dashboard that presents the resulting insights in a simple, presentation-friendly format

The project is organized to be easy to review, run locally, and adapt for further analysis. This public version is intended to be self-contained, with both input data and generated outputs available inside the repository.

## Project Structure

```text
rotate-case/
├── app/
│   └── app.py
├── data/
│   ├── raw/
│   └── README.md
├── output/
├── src/
│   ├── q1_pipeline.py
│   ├── q2_capacity.py
│   └── utils.py
├── requirements.txt
├── README.md
└── .gitignore
```

## Data Pipeline (Question 1)

`src/q1_pipeline.py` loads the raw flight-event CSV files and the aircraft reference JSON file, standardizes schemas and column names, cleans the event data, and produces reusable Parquet layers:

- `flight_events_clean`
- `aircraft_details_clean`
- `flight_summary`
- `flight_summary_enriched`

These outputs are intended to support downstream analysis without reprocessing the raw files each time.

## Capacity Calculation (Question 2)

`src/q2_capacity.py` uses the Question 1 outputs to build a flight-level capacity table by joining flights to aircraft reference data. It also creates:

- `flight_capacity_all`
- `flight_capacity_valid`
- `route_day_capacity`
- `route_capacity_summary`
- quality and exclusion diagnostics

Capacity in this project refers to **theoretical maximum aircraft capacity** based on reference `payload` and `volume`, not actual loaded cargo.

## Dashboard (Question 3)

`app/app.py` is a Streamlit dashboard for presenting the results. It includes:

- an overview page with business-facing KPIs
- route-level analysis
- daily trend analysis
- aircraft contribution analysis

The dashboard reads the processed Parquet outputs from `output/`.

## Setup

### 1. Install dependencies

```bash
pip install -r requirements.txt
```

### 2. Input data

The repository is designed to include the source data under:

```text
data/raw/flight_events/
data/raw/airplane_details.json
```

If you clone the full repository, these files should already be present. You can also replace them with your own local copy if needed.

### 3. Run the pipelines

```bash
python src/q1_pipeline.py
python src/q2_capacity.py
```

### 4. Run the dashboard

```bash
streamlit run app/app.py
```

## CLI Examples

You can also override defaults if needed:

```bash
python src/q1_pipeline.py --flight-events-path data/raw/flight_events --aircraft-json-path data/raw/airplane_details.json --output-dir output
python src/q2_capacity.py --flight-summary-path output/flight_summary --aircraft-details-path output/aircraft_details_clean --output-dir output
streamlit run app/app.py
```

## Key Assumptions

- `flight_id` represents the unit of analysis for one flight leg
- aircraft type is identified through the `equipment` to `code_icao` join
- payload and volume values in the aircraft reference table represent theoretical capacity
- the cleaned Parquet layers are the reusable interface between the questions

## Limitations

- the provided dataset is only a subset of the real-world network
- some flights may have missing or incomplete operational events
- some aircraft reference rows may have missing `payload`, `volume`, or category values
- route and capacity totals depend on successful aircraft matching and available airport data

## Included Data

- `data/raw/` stores the assignment input data used by the pipelines
- `output/` stores generated Parquet outputs so the dashboard can be opened immediately after cloning
- users can rerun the pipelines locally to reproduce the outputs from the included source data

## Notes

- The code uses repo-relative paths so the project can be cloned and run from any local directory
- Local virtual environments, scratch notebooks, and temporary test outputs remain excluded in `.gitignore`
