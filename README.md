# ✈️ Air Cargo Capacity Data Pipeline & Dashboard

[![Streamlit App](https://img.shields.io/badge/Streamlit_App-Live-orange?logo=streamlit&logoColor=white)](https://aircargocapacity.streamlit.app/)
[![FastAPI](https://img.shields.io/badge/FastAPI-Live-green?logo=fastapi&logoColor=white)](https://web-production-5b39c.up.railway.app/docs)

## 🔗 Live Deployments

| Product | URL |
|---|---|
| 📊 Streamlit Dashboard | https://aircargocapacity.streamlit.app |
| ⚡ FastAPI Endpoint | https://web-production-5b39c.up.railway.app/capacity |
| 📖 API Docs (Swagger UI) | https://web-production-5b39c.up.railway.app/docs |

## Overview

This repository contains a complete submission for the Rotate data engineering case:

- `Question 1`: a PySpark pipeline that ingests, cleans, and models flight-event and aircraft-reference data into reusable Parquet tables
- `Question 2`: a PySpark capacity pipeline that estimates theoretical cargo capacity by flight, route, and day
- `Question 3`: a Streamlit dashboard that presents the resulting insights in a simple, presentation-friendly format

The project is organized to be easy to review, run locally, and adapt for further analysis. This public version is intended to be self-contained, with both input data and generated outputs available inside the repository.

## Project Structure

```text
rotate-case/
├── api/
│   ├── api.py
│   └── requirements.txt
├── app/
│   └── app.py
│   └── requirements.txt
├── data/
│   ├── raw/
│   └── README.md
├── output/
├── src/
│   ├── q1_pipeline.py
│   ├── q2_capacity.py
│   └── utils.py
├── Procfile
├── .env.example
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

## API Endpoint

A small **FastAPI** service in `api/` exposes route-level capacity from the `route_day_capacity` Parquet data. Deployed on **Railway**, backed by **AWS S3**.

### Live URL
```
https://web-production-5b39c.up.railway.app
```

### Endpoints

- **GET `/health`** — Returns `{"status": "ok"}` for load balancers and Railway health checks.
- **GET `/capacity`** — Query daily aggregates for an origin–destination pair.
  - **Query parameters:** `origin` and `destination` (3-letter IATA codes; case-insensitive)
  - **Response:** JSON array of objects with `date`, `total_payload_kg`, `total_volume_m3`, and `num_flights`
  - **404** if no rows match the route

### Routes Examples in Dataset

| Origin | Destination | Route |
|--------|-------------|-------|
| GMP | CJU | Seoul → Jeju |
| CJU | GMP | Jeju → Seoul |
| ICN | NAN | Seoul → Fiji |
| NAN | NAN | Fiji → Fiji |
| DXB | NAN | Dubai → Fiji |
| HND | CTS | Tokyo → Sapporo |
| JFK | LHR | New York → London |
| CTS | HND | Sapporo → Tokyo |
| HND | FUK | Tokyo → Fukuoka |
| HND | OKA | Tokyo → Okinawa |

### Example Request

```http
GET /capacity?origin=JFK&destination=LHR
```

### Example Response

```json
[
  {
    "date": "2022-10-08",
    "total_payload_kg": 166835.2,
    "total_volume_m3": 173.5,
    "num_flights": 2
  }
]
```

### Run Locally

```bash
pip install -r api/requirements.txt
uvicorn api.api:app --reload --host 127.0.0.1 --port 8000
```

Copy `.env.example` to `.env` and add your AWS credentials to test against S3, or omit them to use the local `output/` Parquet as fallback.

### Deployment

Deployed on **Railway** using the root `Procfile`. Data is stored on **AWS S3** (`eu-north-1`). Environment variables for AWS credentials are configured in Railway's dashboard.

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
