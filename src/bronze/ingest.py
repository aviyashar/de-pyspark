"""Bronze ingestion: read raw CSV → add ingest metadata → write Parquet."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from .. import config
from ..utils import get_logger, timed
from .schemas import (
    ACTIVE_VEHICLES_SCHEMA,
    DISABLED_TAGS_SCHEMA,
    OFF_ROAD_VEHICLES_SCHEMA,
    VEHICLE_MODELS_SCHEMA,
)

LOG = get_logger("bronze")


def _read_csv(
    spark: SparkSession, path: str, schema: StructType, encoding: str
) -> DataFrame:
    return (
        spark.read.option("header", True)
        .option("delimiter", "|")
        .option("quote", '"')
        .option("encoding", encoding)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema.add("_corrupt_record", "string"))
        .csv(path)
    )


def _add_metadata(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingest_date", F.current_date())
    )


def _write_bronze(df: DataFrame, name: str) -> None:
    target = config.BRONZE_DIR / name
    (
        df.write.mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("_ingest_date")
        .parquet(str(target))
    )
    LOG.info(f"bronze/{name} written → {target}")


def ingest_active_vehicles(spark: SparkSession) -> None:
    with timed(LOG, "bronze.ingest_active_vehicles"):
        df = _read_csv(
            spark,
            str(config.RAW_FILES["active_vehicles"]),
            ACTIVE_VEHICLES_SCHEMA,
            config.ENCODINGS["active_vehicles"],
        )
        if config.DEV_SAMPLE_FRACTION:
            df = df.sample(config.DEV_SAMPLE_FRACTION, seed=42)
        _write_bronze(_add_metadata(df), "active_vehicles")


def ingest_vehicle_models(spark: SparkSession) -> None:
    with timed(LOG, "bronze.ingest_vehicle_models"):
        df = _read_csv(
            spark,
            str(config.RAW_FILES["vehicle_models"]),
            VEHICLE_MODELS_SCHEMA,
            config.ENCODINGS["vehicle_models"],
        )
        _write_bronze(_add_metadata(df), "vehicle_models")


def ingest_off_road_vehicles(spark: SparkSession) -> None:
    with timed(LOG, "bronze.ingest_off_road_vehicles"):
        df = _read_csv(
            spark,
            str(config.RAW_FILES["off_road_vehicles"]),
            OFF_ROAD_VEHICLES_SCHEMA,
            config.ENCODINGS["off_road_vehicles"],
        )
        if config.DEV_SAMPLE_FRACTION:
            df = df.sample(config.DEV_SAMPLE_FRACTION, seed=42)
        _write_bronze(_add_metadata(df), "off_road_vehicles")


def ingest_disabled_tags(spark: SparkSession) -> None:
    with timed(LOG, "bronze.ingest_disabled_tags"):
        df = _read_csv(
            spark,
            str(config.RAW_FILES["disabled_tags"]),
            DISABLED_TAGS_SCHEMA,
            config.ENCODINGS["disabled_tags"],
        )
        df = df.toDF(*[c.lower().replace(" ", "_") for c in df.columns])
        _write_bronze(_add_metadata(df), "disabled_tags")


def run_all(spark: SparkSession) -> None:
    ingest_vehicle_models(spark)
    ingest_disabled_tags(spark)
    ingest_off_road_vehicles(spark)
    ingest_active_vehicles(spark)
