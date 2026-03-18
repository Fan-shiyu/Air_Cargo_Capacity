from __future__ import annotations

import argparse
import re
from pathlib import Path
from typing import Iterable, List

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from utils import (
    OUTPUT_DIR,
    RAW_DATA_DIR,
    create_spark_session,
    persist_dataframe,
    print_dataset_info,
    unpersist_dataframes,
    write_parquet,
)


FLIGHT_EVENTS_SCHEMA = T.StructType(
    [
        T.StructField("address", T.StringType(), True),
        T.StructField("altitude", T.IntegerType(), True),
        T.StructField("callsign", T.StringType(), True),
        T.StructField("date", T.DateType(), True),
        T.StructField("destination_iata", T.StringType(), True),
        T.StructField("destination_icao", T.StringType(), True),
        T.StructField("equipment", T.StringType(), True),
        T.StructField("event", T.StringType(), True),
        T.StructField("flight", T.StringType(), True),
        T.StructField("flight_id", T.LongType(), True),
        T.StructField("latitude", T.DoubleType(), True),
        T.StructField("longitude", T.DoubleType(), True),
        T.StructField("operator", T.StringType(), True),
        T.StructField("origin_iata", T.StringType(), True),
        T.StructField("origin_icao", T.StringType(), True),
        T.StructField("registration", T.StringType(), True),
        T.StructField("runway_landed", T.StringType(), True),
        T.StructField("runway_takeoff", T.StringType(), True),
        T.StructField("time", T.StringType(), True),
    ]
)

AIRCRAFT_SCHEMA = T.StructType(
    [
        T.StructField("code_iata", T.StringType(), True),
        T.StructField("code_icao", T.StringType(), True),
        T.StructField("full_name", T.StringType(), True),
        T.StructField("category", T.StringType(), True),
        T.StructField("average_speed_mph", T.DoubleType(), True),
        T.StructField("volume", T.DoubleType(), True),
        T.StructField("payload", T.DoubleType(), True),
    ]
)


def to_snake_case(name: str) -> str:
    cleaned = re.sub(r"[^0-9a-zA-Z]+", "_", name.strip())
    cleaned = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", cleaned)
    cleaned = re.sub(r"_+", "_", cleaned)
    return cleaned.strip("_").lower()


def standardize_column_names(df: DataFrame) -> DataFrame:
    for old_name in df.columns:
        new_name = to_snake_case(old_name)
        if new_name != old_name:
            df = df.withColumnRenamed(old_name, new_name)
    return df


def ensure_columns(df: DataFrame, schema: T.StructType) -> DataFrame:
    for field in schema.fields:
        if field.name not in df.columns:
            df = df.withColumn(field.name, F.lit(None).cast(field.dataType))
    return df


def trim_all_string_columns(df: DataFrame) -> DataFrame:
    for field in df.schema.fields:
        if isinstance(field.dataType, T.StringType):
            df = df.withColumn(field.name, F.trim(F.col(field.name)))
    return df


def cast_to_schema(df: DataFrame, schema: T.StructType) -> DataFrame:
    df = ensure_columns(df, schema)
    expressions = []
    for field in schema.fields:
        if isinstance(field.dataType, T.DateType):
            expressions.append(F.to_date(F.col(field.name), "yyyy-MM-dd").alias(field.name))
        else:
            expressions.append(F.col(field.name).cast(field.dataType).alias(field.name))
    return df.select(*expressions)


def uppercase_columns(df: DataFrame, columns: Iterable[str]) -> DataFrame:
    for column_name in columns:
        if column_name in df.columns:
            df = df.withColumn(column_name, F.upper(F.col(column_name)))
    return df


def read_csv_files_with_pandas(csv_dir: str | Path) -> pd.DataFrame:
    csv_paths = sorted(Path(csv_dir).glob("*.csv"))
    if not csv_paths:
        raise FileNotFoundError(
            "No CSV files found. Place the extracted flight event files in `data/raw/flight_events/`."
        )

    frames = [
        pd.read_csv(path, sep=";", dtype=str, keep_default_na=True, low_memory=False)
        for path in csv_paths
    ]
    return pd.concat(frames, ignore_index=True, sort=False)


def read_json_lines_with_pandas(json_path: str | Path) -> pd.DataFrame:
    path = Path(json_path)
    if not path.exists():
        raise FileNotFoundError(
            "Aircraft reference file not found. Place `airplane_details.json` in `data/raw/`."
        )
    return pd.read_json(path, lines=True, dtype=False)


def load_flight_events(spark, csv_dir: str | Path) -> DataFrame:
    pandas_df = read_csv_files_with_pandas(csv_dir)
    raw_df = spark.createDataFrame(pandas_df)
    raw_df = standardize_column_names(raw_df)
    return cast_to_schema(raw_df, FLIGHT_EVENTS_SCHEMA)


def load_aircraft_details(spark, json_path: str | Path) -> DataFrame:
    pandas_df = read_json_lines_with_pandas(json_path)
    df = spark.createDataFrame(pandas_df)
    df = standardize_column_names(df)
    return cast_to_schema(df, AIRCRAFT_SCHEMA)


def clean_flight_events(df: DataFrame) -> DataFrame:
    df = ensure_columns(df, FLIGHT_EVENTS_SCHEMA)
    df = trim_all_string_columns(df)
    df = uppercase_columns(
        df,
        [
            "flight",
            "callsign",
            "origin_iata",
            "origin_icao",
            "destination_iata",
            "destination_icao",
            "equipment",
            "registration",
            "operator",
            "runway_takeoff",
            "runway_landed",
            "address",
        ],
    )
    df = df.withColumn("event", F.lower(F.col("event")))
    df = df.withColumn(
        "event_timestamp",
        F.when(
            F.col("date").isNotNull() & F.col("time").isNotNull(),
            F.to_timestamp(
                F.concat_ws(" ", F.date_format(F.col("date"), "yyyy-MM-dd"), F.col("time")),
                "yyyy-MM-dd HH:mm:ss",
            ),
        ).otherwise(F.lit(None).cast(T.TimestampType())),
    )

    return (
        df.select(
            "flight_id",
            "flight",
            "callsign",
            "event",
            "event_timestamp",
            "date",
            "origin_iata",
            "origin_icao",
            "destination_iata",
            "destination_icao",
            "equipment",
            "registration",
            "operator",
            "latitude",
            "longitude",
            "altitude",
            "runway_takeoff",
            "runway_landed",
            "address",
        )
        .dropDuplicates()
    )


def clean_aircraft_details(df: DataFrame) -> DataFrame:
    df = ensure_columns(df, AIRCRAFT_SCHEMA)
    df = trim_all_string_columns(df)
    df = uppercase_columns(df, ["code_icao", "code_iata"])
    return (
        df.select(
            "code_icao",
            "code_iata",
            "full_name",
            "category",
            "average_speed_mph",
            "volume",
            "payload",
        )
        .dropDuplicates(["code_icao"])
    )


def build_flight_summary(flight_events_clean: DataFrame) -> DataFrame:
    return (
        flight_events_clean
        .filter(F.col("flight_id").isNotNull())
        .groupBy("flight_id")
        .agg(
            F.first("flight", ignorenulls=True).alias("flight"),
            F.first("callsign", ignorenulls=True).alias("callsign"),
            F.first("equipment", ignorenulls=True).alias("equipment"),
            F.first("registration", ignorenulls=True).alias("registration"),
            F.first("operator", ignorenulls=True).alias("operator"),
            F.first("origin_iata", ignorenulls=True).alias("origin_iata"),
            F.first("origin_icao", ignorenulls=True).alias("origin_icao"),
            F.first("destination_iata", ignorenulls=True).alias("destination_iata"),
            F.first("destination_icao", ignorenulls=True).alias("destination_icao"),
            F.min(F.when(F.col("event") == "takeoff", F.col("event_timestamp"))).alias("takeoff_timestamp"),
            F.max(F.when(F.col("event") == "landed", F.col("event_timestamp"))).alias("landed_timestamp"),
            F.min(F.when(F.col("event") == "gate_departure", F.col("event_timestamp"))).alias("gate_departure_timestamp"),
            F.max(F.when(F.col("event") == "gate_arrival", F.col("event_timestamp"))).alias("gate_arrival_timestamp"),
            F.first(F.when(F.col("event") == "takeoff", F.col("runway_takeoff")), ignorenulls=True).alias("runway_takeoff"),
            F.first(F.when(F.col("event") == "landed", F.col("runway_landed")), ignorenulls=True).alias("runway_landed"),
        )
    )


def enrich_with_aircraft(flight_summary: DataFrame, aircraft_details_clean: DataFrame) -> DataFrame:
    return (
        flight_summary.alias("f")
        .join(
            aircraft_details_clean.alias("a"),
            F.col("f.equipment") == F.col("a.code_icao"),
            how="left",
        )
        .select(
            F.col("f.flight_id"),
            F.col("f.flight"),
            F.col("f.callsign"),
            F.col("f.equipment"),
            F.col("f.registration"),
            F.col("f.operator"),
            F.col("f.origin_iata"),
            F.col("f.origin_icao"),
            F.col("f.destination_iata"),
            F.col("f.destination_icao"),
            F.col("f.takeoff_timestamp"),
            F.col("f.landed_timestamp"),
            F.col("f.gate_departure_timestamp"),
            F.col("f.gate_arrival_timestamp"),
            F.col("f.runway_takeoff"),
            F.col("f.runway_landed"),
            F.col("a.full_name"),
            F.col("a.category"),
            F.col("a.average_speed_mph"),
            F.col("a.volume"),
            F.col("a.payload"),
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="PySpark pipeline for Rotate Question 1")
    parser.add_argument(
        "--flight-events-path",
        default=str(RAW_DATA_DIR / "flight_events"),
        help="Directory containing extracted flight event CSV files",
    )
    parser.add_argument(
        "--aircraft-json-path",
        default=str(RAW_DATA_DIR / "airplane_details.json"),
        help="Path to airplane_details.json",
    )
    parser.add_argument(
        "--output-dir",
        default=str(OUTPUT_DIR),
        help="Base output directory for Parquet tables",
    )
    args = parser.parse_args()

    spark = create_spark_session(app_name="rotate-question-1")
    managed_dataframes: List[DataFrame] = []

    try:
        flight_events_raw = persist_dataframe(load_flight_events(spark, args.flight_events_path))
        aircraft_raw = persist_dataframe(load_aircraft_details(spark, args.aircraft_json_path))
        managed_dataframes.extend([flight_events_raw, aircraft_raw])

        print_dataset_info("flight_events_raw", flight_events_raw)
        print_dataset_info("aircraft_raw", aircraft_raw)

        flight_events_clean = persist_dataframe(clean_flight_events(flight_events_raw))
        aircraft_details_clean = persist_dataframe(clean_aircraft_details(aircraft_raw))
        flight_summary = persist_dataframe(build_flight_summary(flight_events_clean))
        flight_summary_enriched = persist_dataframe(enrich_with_aircraft(flight_summary, aircraft_details_clean))
        managed_dataframes.extend(
            [
                flight_events_clean,
                aircraft_details_clean,
                flight_summary,
                flight_summary_enriched,
            ]
        )

        print_dataset_info("flight_events_clean", flight_events_clean)
        print_dataset_info("aircraft_details_clean", aircraft_details_clean)
        print_dataset_info("flight_summary", flight_summary)
        print_dataset_info("flight_summary_enriched", flight_summary_enriched)

        output_dir = Path(args.output_dir)
        write_parquet(flight_events_clean, output_dir / "flight_events_clean", partition_cols=["date"])
        write_parquet(aircraft_details_clean, output_dir / "aircraft_details_clean")
        write_parquet(flight_summary, output_dir / "flight_summary")
        write_parquet(flight_summary_enriched, output_dir / "flight_summary_enriched")

        print("\nQuestion 1 Parquet outputs written successfully.")
    finally:
        unpersist_dataframes(managed_dataframes)
        spark.stop()


if __name__ == "__main__":
    main()
