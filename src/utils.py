from __future__ import annotations

import shutil
from pathlib import Path
from typing import Iterable, List, Optional

import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
OUTPUT_DIR = PROJECT_ROOT / "output"


def create_spark_session(app_name: str, shuffle_partitions: int = 8) -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_parquet_with_pandas(parquet_path: str | Path) -> pd.DataFrame:
    path = Path(parquet_path)
    if not path.exists():
        raise FileNotFoundError(f"Parquet path not found: {path}")
    return pd.read_parquet(path, dtype_backend="numpy_nullable")


def write_parquet(
    df: DataFrame,
    output_path: str | Path,
    partition_cols: Optional[List[str]] = None,
    mode: str = "overwrite",
) -> None:
    output_dir = Path(output_path)
    if mode == "overwrite" and output_dir.exists():
        shutil.rmtree(output_dir)

    output_dir.mkdir(parents=True, exist_ok=True)
    pandas_df = df.toPandas()

    if partition_cols:
        for partition_col in partition_cols:
            if partition_col not in pandas_df.columns:
                raise ValueError(f"Partition column '{partition_col}' not found in DataFrame")

        grouped = pandas_df.groupby(partition_cols, dropna=False)
        for keys, group in grouped:
            if not isinstance(keys, tuple):
                keys = (keys,)

            partition_dir = output_dir
            for column_name, value in zip(partition_cols, keys):
                partition_value = "__HIVE_DEFAULT_PARTITION__" if pd.isna(value) else str(value)
                partition_dir = partition_dir / f"{column_name}={partition_value}"

            partition_dir.mkdir(parents=True, exist_ok=True)
            group.to_parquet(partition_dir / "part-00000.parquet", index=False, compression="snappy")
    else:
        pandas_df.to_parquet(output_dir / "part-00000.parquet", index=False, compression="snappy")


def persist_dataframe(df: DataFrame) -> DataFrame:
    return df.persist(StorageLevel.MEMORY_AND_DISK)


def unpersist_dataframes(dataframes: Iterable[DataFrame]) -> None:
    for df in dataframes:
        try:
            df.unpersist()
        except Exception:
            pass


def print_dataset_info(name: str, df: DataFrame) -> None:
    print(f"\n=== {name} ===")
    print(f"Row count: {df.count()}")
    df.printSchema()
