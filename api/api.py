from __future__ import annotations

import os
import re
from contextlib import asynccontextmanager
from io import BytesIO
from pathlib import Path
from typing import Any

import boto3
import pandas as pd
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query

PROJECT_ROOT = Path(__file__).resolve().parent.parent
LOCAL_PARQUET_PATH = PROJECT_ROOT / "output" / "route_day_capacity"
S3_OBJECT_KEY = "part-00000.parquet"

IATA_RE = re.compile(r"^[A-Za-z]{3}$")

# q2_capacity.py writes Parquet with these names; API JSON uses the *_kg / *_m3 / num_flights names.
_SCHEMA_ALIASES = {
    "total_payload_capacity": "total_payload_kg",
    "total_volume_capacity": "total_volume_m3",
    "number_of_flights": "num_flights",
}

_REQUIRED_COLUMNS = (
    "origin_iata",
    "destination_iata",
    "date",
    "total_payload_kg",
    "total_volume_m3",
    "num_flights",
)

_route_df: pd.DataFrame | None = None


def _assert_required_columns(df: pd.DataFrame) -> None:
    missing = [c for c in _REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise RuntimeError(
            "route_day_capacity data is missing expected columns after alias mapping: "
            f"{missing}. Columns present: {list(df.columns)}"
        )


def _load_dotenv() -> None:
    load_dotenv(PROJECT_ROOT / ".env")


def _aws_env_configured() -> bool:
    return bool(
        os.getenv("AWS_ACCESS_KEY_ID")
        and os.getenv("AWS_SECRET_ACCESS_KEY")
        and os.getenv("AWS_BUCKET_NAME")
    )


def _read_parquet_from_s3() -> pd.DataFrame:
    bucket = os.environ["AWS_BUCKET_NAME"]
    region = os.getenv("AWS_REGION", "eu-north-1")
    client = boto3.client(
        "s3",
        region_name=region,
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    )
    response = client.get_object(Bucket=bucket, Key=S3_OBJECT_KEY)
    return pd.read_parquet(BytesIO(response["Body"].read()))


def _read_parquet_local() -> pd.DataFrame:
    if not LOCAL_PARQUET_PATH.exists():
        raise FileNotFoundError(
            f"Parquet not found at {LOCAL_PARQUET_PATH}. "
            "Run the pipelines to generate output, or configure AWS credentials to load from S3."
        )
    return pd.read_parquet(LOCAL_PARQUET_PATH)


def load_route_day_dataframe() -> pd.DataFrame:
    _load_dotenv()
    if _aws_env_configured():
        return _read_parquet_from_s3()
    return _read_parquet_local()


def _normalize_parquet_schema(df: pd.DataFrame) -> pd.DataFrame:
    """Align column names with the API contract (pipeline Parquet uses *_capacity / number_of_flights)."""
    out = df.copy()
    for old, new in _SCHEMA_ALIASES.items():
        if old in out.columns and new not in out.columns:
            out = out.rename(columns={old: new})
    return out


def _normalize_iata_columns(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["origin_iata"] = out["origin_iata"].astype(str).str.strip().str.upper()
    out["destination_iata"] = out["destination_iata"].astype(str).str.strip().str.upper()
    return out


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _route_df
    _route_df = load_route_day_dataframe()
    _route_df = _normalize_parquet_schema(_route_df)
    _route_df = _normalize_iata_columns(_route_df)
    _assert_required_columns(_route_df)
    yield


app = FastAPI(lifespan=lifespan)


def _parse_iata(param_name: str, value: str) -> str:
    raw = value.strip()
    if not IATA_RE.fullmatch(raw):
        raise HTTPException(
            status_code=422,
            detail=f"{param_name} must be exactly 3 letters (IATA code).",
        )
    return raw.upper()


def _row_to_item(row: pd.Series) -> dict[str, Any] | None:
    ts = pd.to_datetime(row["date"], errors="coerce", utc=False)
    if pd.isna(ts):
        return None
    date_str = ts.date().isoformat()
    payload = row["total_payload_kg"]
    volume = row["total_volume_m3"]
    n = row["num_flights"]
    return {
        "date": date_str,
        "total_payload_kg": float(payload) if pd.notna(payload) else None,
        "total_volume_m3": float(volume) if pd.notna(volume) else None,
        "num_flights": int(n) if pd.notna(n) else None,
    }


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/capacity")
def capacity(
    origin: str = Query(..., description="Origin IATA (3 letters)"),
    destination: str = Query(..., description="Destination IATA (3 letters)"),
) -> list[dict[str, Any]]:
    if _route_df is None:
        raise HTTPException(status_code=503, detail="Dataset not loaded.")

    o = _parse_iata("origin", origin)
    d = _parse_iata("destination", destination)

    filtered = _route_df[
        (_route_df["origin_iata"] == o) & (_route_df["destination_iata"] == d)
    ]
    if filtered.empty:
        raise HTTPException(
            status_code=404,
            detail=f"No route_day_capacity data found for origin={o} and destination={d}.",
        )

    sort_key = pd.to_datetime(filtered["date"], errors="coerce")
    filtered = filtered.assign(_sort=sort_key).sort_values("_sort").drop(columns=["_sort"])
    items = [_row_to_item(row) for _, row in filtered.iterrows()]
    items = [x for x in items if x is not None]
    if not items:
        raise HTTPException(
            status_code=404,
            detail=f"No valid dated rows for origin={o} and destination={d}.",
        )
    return items
