"""Gold I/O helpers — reference loaders and writer."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from .. import config
from ..utils import get_logger

LOG = get_logger("gold")


def read_reference(spark: SparkSession, name: str) -> DataFrame:
    path = config.REF_FILES[name]
    return (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .option("encoding", "UTF-8")
        .csv(str(path))
    )


def read_silver(spark: SparkSession, name: str) -> DataFrame:
    return spark.read.parquet(str(config.SILVER_DIR / name))


def write_gold(
    df: DataFrame,
    name: str,
    *,
    partition_by: list[str] | None = None,
    num_files: int = 1,
) -> None:
    target = config.GOLD_DIR / name
    out = df.coalesce(num_files) if num_files else df
    writer = out.write.mode("overwrite").option("compression", "snappy")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(str(target))
    LOG.info(f"gold/{name} written → {target}")
