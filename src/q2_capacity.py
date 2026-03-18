from __future__ import annotations

import argparse
from pathlib import Path
from typing import Iterable, List, Sequence, Tuple

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from utils import (
    OUTPUT_DIR,
    create_spark_session,
    persist_dataframe,
    print_dataset_info,
    read_parquet_with_pandas,
    unpersist_dataframes,
    write_parquet,
)


CAPACITY_OUTPUT_COLUMNS = [
    "flight_id",
    "flight",
    "callsign",
    "operator",
    "registration",
    "equipment",
    "full_name",
    "category",
    "origin_iata",
    "origin_icao",
    "destination_iata",
    "destination_icao",
    "gate_departure_timestamp",
    "takeoff_timestamp",
    "landed_timestamp",
    "gate_arrival_timestamp",
    "runway_takeoff",
    "runway_landed",
    "volume",
    "payload",
]


FLIGHT_SUMMARY_SCHEMA = T.StructType(
    [
        T.StructField("flight_id", T.LongType(), True),
        T.StructField("flight", T.StringType(), True),
        T.StructField("callsign", T.StringType(), True),
        T.StructField("equipment", T.StringType(), True),
        T.StructField("registration", T.StringType(), True),
        T.StructField("operator", T.StringType(), True),
        T.StructField("origin_iata", T.StringType(), True),
        T.StructField("origin_icao", T.StringType(), True),
        T.StructField("destination_iata", T.StringType(), True),
        T.StructField("destination_icao", T.StringType(), True),
        T.StructField("takeoff_timestamp", T.TimestampType(), True),
        T.StructField("landed_timestamp", T.TimestampType(), True),
        T.StructField("gate_departure_timestamp", T.TimestampType(), True),
        T.StructField("gate_arrival_timestamp", T.TimestampType(), True),
        T.StructField("runway_takeoff", T.StringType(), True),
        T.StructField("runway_landed", T.StringType(), True),
    ]
)


AIRCRAFT_DETAILS_SCHEMA = T.StructType(
    [
        T.StructField("code_icao", T.StringType(), True),
        T.StructField("code_iata", T.StringType(), True),
        T.StructField("full_name", T.StringType(), True),
        T.StructField("category", T.StringType(), True),
        T.StructField("average_speed_mph", T.DoubleType(), True),
        T.StructField("volume", T.DoubleType(), True),
        T.StructField("payload", T.DoubleType(), True),
    ]
)


def trim_and_uppercase(df: DataFrame, columns: Iterable[str]) -> DataFrame:
    for column_name in columns:
        if column_name in df.columns:
            df = df.withColumn(column_name, F.upper(F.trim(F.col(column_name))))
    return df


def load_input_tables(
    spark,
    flight_summary_path: str | Path,
    aircraft_details_path: str | Path,
) -> Tuple[DataFrame, DataFrame]:
    flight_summary = spark.createDataFrame(
        read_parquet_with_pandas(flight_summary_path),
        schema=FLIGHT_SUMMARY_SCHEMA,
    )
    aircraft_details_clean = spark.createDataFrame(
        read_parquet_with_pandas(aircraft_details_path),
        schema=AIRCRAFT_DETAILS_SCHEMA,
    )
    return flight_summary, aircraft_details_clean


def validate_flight_summary(flight_summary: DataFrame) -> Tuple[DataFrame, DataFrame, DataFrame]:
    flight_summary = trim_and_uppercase(
        flight_summary,
        [
            "flight",
            "callsign",
            "operator",
            "registration",
            "equipment",
            "origin_iata",
            "origin_icao",
            "destination_iata",
            "destination_icao",
            "runway_takeoff",
            "runway_landed",
        ],
    )

    duplicate_flights = (
        flight_summary
        .groupBy("flight_id")
        .count()
        .filter(F.col("count") > 1)
        .withColumnRenamed("count", "duplicate_row_count")
    )

    conflicting_duplicate_flights = (
        flight_summary
        .filter(F.col("flight_id").isNotNull())
        .groupBy("flight_id")
        .agg(
            F.count("*").alias("duplicate_row_count"),
            F.countDistinct("equipment").alias("distinct_equipment_count"),
            F.countDistinct("origin_iata").alias("distinct_origin_iata_count"),
            F.countDistinct("destination_iata").alias("distinct_destination_iata_count"),
            F.countDistinct("origin_icao").alias("distinct_origin_icao_count"),
            F.countDistinct("destination_icao").alias("distinct_destination_icao_count"),
        )
        .filter(
            (F.col("duplicate_row_count") > 1)
            & (
                (F.col("distinct_equipment_count") > 1)
                | (F.col("distinct_origin_iata_count") > 1)
                | (F.col("distinct_destination_iata_count") > 1)
                | (F.col("distinct_origin_icao_count") > 1)
                | (F.col("distinct_destination_icao_count") > 1)
            )
        )
    )

    sort_window = Window.partitionBy("flight_id").orderBy(
        F.col("takeoff_timestamp").desc_nulls_last(),
        F.col("gate_departure_timestamp").desc_nulls_last(),
        F.col("landed_timestamp").desc_nulls_last(),
        F.col("gate_arrival_timestamp").desc_nulls_last(),
    )

    flight_summary_validated = (
        flight_summary
        .withColumn("_row_number", F.row_number().over(sort_window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

    return flight_summary_validated, duplicate_flights, conflicting_duplicate_flights


def prepare_aircraft_details(aircraft_details_clean: DataFrame) -> DataFrame:
    aircraft_details_clean = trim_and_uppercase(aircraft_details_clean, ["code_icao", "code_iata"])

    aircraft_window = Window.partitionBy("code_icao").orderBy(
        F.col("volume").desc_nulls_last(),
        F.col("payload").desc_nulls_last(),
        F.col("full_name").asc_nulls_last(),
    )

    return (
        aircraft_details_clean
        .filter(F.col("code_icao").isNotNull())
        .withColumn("_row_number", F.row_number().over(aircraft_window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )


def build_flight_capacity(
    flight_summary: DataFrame,
    aircraft_details_clean: DataFrame,
) -> Tuple[DataFrame, DataFrame, DataFrame, DataFrame]:
    flight_capacity_all = (
        flight_summary.alias("f")
        .join(
            aircraft_details_clean.alias("a"),
            F.col("f.equipment") == F.col("a.code_icao"),
            how="left",
        )
        .withColumn("aircraft_match_found", F.col("a.code_icao").isNotNull())
        .withColumn("missing_origin_destination_flag", F.col("f.origin_iata").isNull() | F.col("f.destination_iata").isNull())
        .withColumn("missing_volume_flag", F.col("a.volume").isNull())
        .withColumn("missing_payload_flag", F.col("a.payload").isNull())
        .withColumn(
            "exclusion_reason",
            F.when(F.col("f.flight_id").isNull(), F.lit("missing_flight_id"))
            .when(F.col("f.equipment").isNull(), F.lit("missing_equipment"))
            .when(F.col("a.code_icao").isNull(), F.lit("unmatched_aircraft"))
            .when(F.col("a.volume").isNull(), F.lit("missing_volume"))
            .when(F.col("a.payload").isNull(), F.lit("missing_payload"))
            .when(
                F.col("f.origin_iata").isNull() | F.col("f.destination_iata").isNull(),
                F.lit("missing_route_info"),
            )
            .otherwise(F.lit("valid"))
        )
        .withColumn("capacity_record_valid", F.col("exclusion_reason") == F.lit("valid"))
        .select(
            F.col("f.flight_id").alias("flight_id"),
            F.col("f.flight").alias("flight"),
            F.col("f.callsign").alias("callsign"),
            F.col("f.operator").alias("operator"),
            F.col("f.registration").alias("registration"),
            F.col("f.equipment").alias("equipment"),
            F.col("a.full_name").alias("full_name"),
            F.col("a.category").alias("category"),
            F.col("f.origin_iata").alias("origin_iata"),
            F.col("f.origin_icao").alias("origin_icao"),
            F.col("f.destination_iata").alias("destination_iata"),
            F.col("f.destination_icao").alias("destination_icao"),
            F.col("f.gate_departure_timestamp").alias("gate_departure_timestamp"),
            F.col("f.takeoff_timestamp").alias("takeoff_timestamp"),
            F.col("f.landed_timestamp").alias("landed_timestamp"),
            F.col("f.gate_arrival_timestamp").alias("gate_arrival_timestamp"),
            F.col("f.runway_takeoff").alias("runway_takeoff"),
            F.col("f.runway_landed").alias("runway_landed"),
            F.col("a.volume").alias("volume"),
            F.col("a.payload").alias("payload"),
            F.col("a.code_icao").alias("matched_code_icao"),
            F.col("aircraft_match_found"),
            F.col("missing_origin_destination_flag"),
            F.col("missing_volume_flag"),
            F.col("missing_payload_flag"),
            F.col("exclusion_reason"),
            F.col("capacity_record_valid"),
        )
    )

    flight_capacity_valid = (
        flight_capacity_all
        .filter(F.col("capacity_record_valid"))
        .select(*CAPACITY_OUTPUT_COLUMNS)
    )

    unmatched_equipment = (
        flight_capacity_all
        .filter(F.col("equipment").isNotNull() & ~F.col("aircraft_match_found"))
        .groupBy("equipment")
        .agg(F.countDistinct("flight_id").alias("number_of_flights"))
        .orderBy(F.desc("number_of_flights"), F.asc("equipment"))
    )

    exclusion_summary = (
        flight_capacity_all
        .groupBy("exclusion_reason")
        .agg(F.count("*").alias("number_of_flights"))
        .orderBy(F.desc("number_of_flights"), F.asc("exclusion_reason"))
    )

    return flight_capacity_all, flight_capacity_valid, unmatched_equipment, exclusion_summary


def build_capacity_quality_report(
    spark,
    flight_summary_raw: DataFrame,
    flight_summary_validated: DataFrame,
    duplicate_flights: DataFrame,
    conflicting_duplicate_flights: DataFrame,
    flight_capacity_all: DataFrame,
    flight_capacity_valid: DataFrame,
) -> DataFrame:
    flight_summary_metrics = flight_summary_validated.agg(
        F.count("*").cast("long").alias("total_flights"),
        F.sum(F.when(F.col("equipment").isNull(), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("null_equipment"),
        F.sum(
            F.when(
                F.col("origin_iata").isNull()
                | F.col("destination_iata").isNull()
                | F.col("origin_icao").isNull()
                | F.col("destination_icao").isNull(),
                F.lit(1),
            ).otherwise(F.lit(0))
        ).cast("long").alias("missing_origin_or_destination"),
        F.sum(
            F.when(
                F.coalesce(F.col("takeoff_timestamp"), F.col("gate_departure_timestamp")).isNull(),
                F.lit(1),
            ).otherwise(F.lit(0))
        ).cast("long").alias("missing_operating_date"),
    ).first()

    flight_capacity_metrics = flight_capacity_all.agg(
        F.sum(
            F.when(F.col("equipment").isNotNull() & ~F.col("aircraft_match_found"), F.lit(1)).otherwise(F.lit(0))
        ).cast("long").alias("unmatched_aircraft"),
        F.sum(
            F.when(F.col("aircraft_match_found") & F.col("volume").isNull(), F.lit(1)).otherwise(F.lit(0))
        ).cast("long").alias("null_volume"),
        F.sum(
            F.when(F.col("aircraft_match_found") & F.col("payload").isNull(), F.lit(1)).otherwise(F.lit(0))
        ).cast("long").alias("null_payload"),
    ).first()

    total_flights = flight_summary_metrics["total_flights"]
    duplicate_flight_ids = duplicate_flights.count()
    conflicting_duplicate_flight_ids = conflicting_duplicate_flights.count()
    duplicate_rows_removed = flight_summary_raw.count() - total_flights
    null_equipment = flight_summary_metrics["null_equipment"]
    unmatched_aircraft = flight_capacity_metrics["unmatched_aircraft"]
    null_volume = flight_capacity_metrics["null_volume"]
    null_payload = flight_capacity_metrics["null_payload"]
    missing_origin_or_destination = flight_summary_metrics["missing_origin_or_destination"]
    missing_operating_date = flight_summary_metrics["missing_operating_date"]
    valid_flights = flight_capacity_valid.count()

    metrics: Sequence[Tuple[str, int]] = [
        ("total_flights", total_flights),
        ("duplicate_flight_ids", duplicate_flight_ids),
        ("conflicting_duplicate_flight_ids", conflicting_duplicate_flight_ids),
        ("duplicate_rows_removed", duplicate_rows_removed),
        ("flights_with_null_equipment", null_equipment),
        ("flights_unmatched_to_aircraft_table", unmatched_aircraft),
        ("flights_with_null_volume", null_volume),
        ("flights_with_null_payload", null_payload),
        ("flights_missing_origin_or_destination", missing_origin_or_destination),
        ("validated_flights_missing_operating_date", missing_operating_date),
        ("valid_flights_after_filtering", valid_flights),
    ]

    return spark.createDataFrame(metrics, schema="metric string, count long")


def build_route_day_capacity(flight_capacity_valid: DataFrame) -> DataFrame:
    return (
        flight_capacity_valid
        .withColumn(
            "operating_date",
            F.to_date(F.coalesce(F.col("takeoff_timestamp"), F.col("gate_departure_timestamp"))),
        )
        .filter(F.col("operating_date").isNotNull())
        .groupBy("operating_date", "origin_iata", "destination_iata")
        .agg(
            F.countDistinct("flight_id").alias("number_of_flights"),
            F.sum("volume").alias("total_volume_capacity"),
            F.sum("payload").alias("total_payload_capacity"),
        )
        .withColumnRenamed("operating_date", "date")
        .orderBy("date", "origin_iata", "destination_iata")
    )


def build_route_capacity_summary(flight_capacity_valid: DataFrame) -> DataFrame:
    return (
        flight_capacity_valid
        .groupBy("origin_iata", "destination_iata")
        .agg(
            F.countDistinct("flight_id").alias("number_of_flights"),
            F.sum("volume").alias("total_volume_capacity"),
            F.sum("payload").alias("total_payload_capacity"),
            F.avg("volume").alias("avg_volume_capacity_per_flight"),
            F.avg("payload").alias("avg_payload_capacity_per_flight"),
        )
        .orderBy(F.desc("total_payload_capacity"), "origin_iata", "destination_iata")
    )


def show_top_routes(route_capacity_summary: DataFrame) -> Tuple[DataFrame, DataFrame]:
    top_routes_by_payload = route_capacity_summary.orderBy(
        F.desc("total_payload_capacity"),
        F.desc("number_of_flights"),
        F.asc("origin_iata"),
        F.asc("destination_iata"),
    ).limit(10)

    top_routes_by_volume = route_capacity_summary.orderBy(
        F.desc("total_volume_capacity"),
        F.desc("number_of_flights"),
        F.asc("origin_iata"),
        F.asc("destination_iata"),
    ).limit(10)

    return top_routes_by_payload, top_routes_by_volume


def main() -> None:
    parser = argparse.ArgumentParser(description="PySpark capacity pipeline for Rotate Question 2")
    parser.add_argument(
        "--flight-summary-path",
        default=str(OUTPUT_DIR / "flight_summary"),
        help="Path to the flight_summary Parquet table",
    )
    parser.add_argument(
        "--aircraft-details-path",
        default=str(OUTPUT_DIR / "aircraft_details_clean"),
        help="Path to the aircraft_details_clean Parquet table",
    )
    parser.add_argument(
        "--output-dir",
        default=str(OUTPUT_DIR),
        help="Base output directory for Question 2 Parquet tables",
    )
    parser.add_argument(
        "--show-previews",
        action="store_true",
        help="Show sample rows for the main outputs",
    )
    parser.add_argument(
        "--preview-rows",
        type=int,
        default=10,
        help="Number of rows to show when --show-previews is enabled",
    )
    args = parser.parse_args()

    spark = create_spark_session(app_name="rotate-question-2")
    managed_dataframes: List[DataFrame] = []

    try:
        flight_summary_raw, aircraft_details_raw = load_input_tables(
            spark,
            args.flight_summary_path,
            args.aircraft_details_path,
        )
        flight_summary_raw = persist_dataframe(flight_summary_raw)
        aircraft_details_raw = persist_dataframe(aircraft_details_raw)
        managed_dataframes.extend([flight_summary_raw, aircraft_details_raw])

        flight_summary_validated, duplicate_flights, conflicting_duplicate_flights = validate_flight_summary(flight_summary_raw)
        flight_summary_validated = persist_dataframe(flight_summary_validated)
        duplicate_flights = persist_dataframe(duplicate_flights)
        conflicting_duplicate_flights = persist_dataframe(conflicting_duplicate_flights)
        aircraft_details_prepared = persist_dataframe(prepare_aircraft_details(aircraft_details_raw))
        managed_dataframes.extend(
            [
                flight_summary_validated,
                duplicate_flights,
                conflicting_duplicate_flights,
                aircraft_details_prepared,
            ]
        )

        flight_capacity_all, flight_capacity_valid, unmatched_equipment, exclusion_summary = build_flight_capacity(
            flight_summary_validated,
            aircraft_details_prepared,
        )
        flight_capacity_all = persist_dataframe(flight_capacity_all)
        flight_capacity_valid = persist_dataframe(flight_capacity_valid)
        unmatched_equipment = persist_dataframe(unmatched_equipment)
        exclusion_summary = persist_dataframe(exclusion_summary)
        managed_dataframes.extend(
            [
                flight_capacity_all,
                flight_capacity_valid,
                unmatched_equipment,
                exclusion_summary,
            ]
        )

        capacity_data_quality_report = build_capacity_quality_report(
            spark,
            flight_summary_raw,
            flight_summary_validated,
            duplicate_flights,
            conflicting_duplicate_flights,
            flight_capacity_all,
            flight_capacity_valid,
        )
        capacity_data_quality_report = persist_dataframe(capacity_data_quality_report)
        route_day_capacity = persist_dataframe(build_route_day_capacity(flight_capacity_valid))
        route_capacity_summary = persist_dataframe(build_route_capacity_summary(flight_capacity_valid))
        top_routes_by_payload, top_routes_by_volume = show_top_routes(route_capacity_summary)
        top_routes_by_payload = persist_dataframe(top_routes_by_payload)
        top_routes_by_volume = persist_dataframe(top_routes_by_volume)
        managed_dataframes.extend(
            [
                capacity_data_quality_report,
                route_day_capacity,
                route_capacity_summary,
                top_routes_by_payload,
                top_routes_by_volume,
            ]
        )

        print_dataset_info("flight_summary_validated", flight_summary_validated)
        print_dataset_info("flight_capacity_all", flight_capacity_all)
        print_dataset_info("flight_capacity_valid", flight_capacity_valid)
        print_dataset_info("capacity_data_quality_report", capacity_data_quality_report)
        print_dataset_info("route_day_capacity", route_day_capacity)
        print_dataset_info("route_capacity_summary", route_capacity_summary)

        if args.show_previews:
            preview_rows = args.preview_rows
            flight_capacity_all.show(preview_rows, truncate=False)
            flight_capacity_valid.show(preview_rows, truncate=False)
            capacity_data_quality_report.show(20, truncate=False)
            conflicting_duplicate_flights.show(20, truncate=False)
            unmatched_equipment.show(20, truncate=False)
            exclusion_summary.show(20, truncate=False)
            route_day_capacity.show(preview_rows, truncate=False)
            route_capacity_summary.show(preview_rows, truncate=False)
            top_routes_by_payload.show(preview_rows, truncate=False)
            top_routes_by_volume.show(preview_rows, truncate=False)

        output_dir = Path(args.output_dir)
        write_parquet(flight_capacity_all, output_dir / "flight_capacity_all")
        write_parquet(flight_capacity_valid, output_dir / "flight_capacity_valid")
        write_parquet(capacity_data_quality_report, output_dir / "capacity_data_quality_report")
        write_parquet(conflicting_duplicate_flights, output_dir / "conflicting_duplicate_flights")
        write_parquet(unmatched_equipment, output_dir / "unmatched_equipment")
        write_parquet(exclusion_summary, output_dir / "capacity_exclusion_summary")
        write_parquet(route_day_capacity, output_dir / "route_day_capacity")
        write_parquet(route_capacity_summary, output_dir / "route_capacity_summary")
        write_parquet(top_routes_by_payload, output_dir / "top_routes_by_payload")
        write_parquet(top_routes_by_volume, output_dir / "top_routes_by_volume")

        print("\nQuestion 2 Parquet outputs written successfully.")
    finally:
        unpersist_dataframes(managed_dataframes)
        spark.stop()


if __name__ == "__main__":
    main()
