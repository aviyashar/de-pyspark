"""Silver layer: cleaning, typing, dedup, quarantine, enrichment."""
from __future__ import annotations

from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from .. import config
from ..utils import age_tier_udf, get_logger, is_valid_vin_udf, normalize_fuel_udf, timed

LOG = get_logger("silver")

CURRENT_YEAR = datetime.now().year


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _read_bronze(spark: SparkSession, name: str) -> DataFrame:
    return spark.read.parquet(str(config.BRONZE_DIR / name))


def _trim_strings(df: DataFrame) -> DataFrame:
    for f in df.schema.fields:
        if f.dataType.simpleString() == "string":
            df = df.withColumn(
                f.name,
                F.when(F.trim(F.col(f.name)) == "", None).otherwise(F.trim(F.col(f.name))),
            )
    return df


def _pad_license(col: str) -> "F.Column":
    return F.lpad(F.regexp_replace(F.col(col), r"[^0-9]", ""), 8, "0")


def _parse_date(col: str) -> "F.Column":
    """Best-effort: tries yyyy-MM-dd then yyyyMMdd."""
    c = F.col(col)
    return F.coalesce(
        F.to_date(c, "yyyy-MM-dd"),
        F.to_date(c, "yyyyMMdd"),
        F.to_date(c, "dd/MM/yyyy"),
    )


def _quarantine(df: DataFrame, name: str, bad_filter: "F.Column") -> DataFrame:
    """Split df into (good, bad), write bad to quarantine, return good."""
    bad = df.where(bad_filter)
    bad_count = bad.count()
    if bad_count > 0:
        path = config.QUARANTINE_DIR / name
        bad.write.mode("overwrite").parquet(str(path))
        LOG.warning(f"silver/{name}: quarantined {bad_count:,} bad rows → {path}")
    return df.where(~bad_filter)


def _write_silver(df: DataFrame, name: str, partition_by: list[str] | None = None) -> None:
    target = config.SILVER_DIR / name
    writer = df.write.mode("overwrite").option("compression", "snappy")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(str(target))
    LOG.info(f"silver/{name} written → {target}")


# ---------------------------------------------------------------------------
# Dataset-level transforms
# ---------------------------------------------------------------------------

def build_silver_vehicle_models(spark: SparkSession) -> DataFrame:
    with timed(LOG, "silver.vehicle_models"):
        df = _read_bronze(spark, "vehicle_models")
        df = _trim_strings(df)
        df = (
            df.withColumn("shnat_yitzur", F.col("shnat_yitzur").cast("int"))
            .withColumn(
                "mispar_rechavim_pailim", F.col("mispar_rechavim_pailim").cast("int")
            )
            .withColumn(
                "mispar_rechavim_le_pailim",
                F.col("mispar_rechavim_le_pailim").cast("int"),
            )
        )
        bad = (
            F.col("tozeret_cd").isNull()
            | F.col("degem_cd").isNull()
            | F.col("_corrupt_record").isNotNull()
        )
        df = _quarantine(df, "vehicle_models", bad)
        df = df.drop("_corrupt_record")
        _write_silver(df, "vehicle_models")
        return df


def build_silver_active_vehicles(spark: SparkSession) -> DataFrame:
    with timed(LOG, "silver.active_vehicles"):
        df = _read_bronze(spark, "active_vehicles")
        df = _trim_strings(df)

        df = (
            df.withColumn("mispar_rechev", _pad_license("mispar_rechev"))
            .withColumn("shnat_yitzur", F.col("shnat_yitzur").cast("int"))
            .withColumn("mivchan_acharon_dt", _parse_date("mivchan_acharon_dt"))
            .withColumn("tokef_dt", _parse_date("tokef_dt"))
            .withColumn("moed_aliya_lakvish", _parse_date("moed_aliya_lakvish"))
            .withColumn("fuel_type_normalized", normalize_fuel_udf(F.col("sug_delek_nm")))
            .withColumn("is_valid_vin", is_valid_vin_udf(F.col("misgeret")))
        )

        bad = (
            F.col("mispar_rechev").isNull()
            | F.col("shnat_yitzur").isNull()
            | (F.col("shnat_yitzur") < F.lit(1950))
            | (F.col("shnat_yitzur") > F.lit(CURRENT_YEAR + 1))
            | F.col("_corrupt_record").isNotNull()
        )
        df = _quarantine(df, "active_vehicles", bad)
        df = df.drop("_corrupt_record")

        w = Window.partitionBy("mispar_rechev").orderBy(F.col("_ingest_ts").desc())
        df = df.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1).drop("_rn")

        _write_silver(df, "active_vehicles", partition_by=["shnat_yitzur"])
        return df


def build_silver_off_road_vehicles(spark: SparkSession) -> DataFrame:
    with timed(LOG, "silver.off_road_vehicles"):
        df = _read_bronze(spark, "off_road_vehicles")
        df = _trim_strings(df)

        df = (
            df.withColumn("mispar_rechev", _pad_license("mispar_rechev"))
            .withColumn("shnat_yitzur", F.col("shnat_yitzur").cast("int"))
            .withColumn("bitul_dt", _parse_date("bitul_dt"))
            .withColumn("moed_aliya_lakvish", _parse_date("moed_aliya_lakvish"))
            .withColumn("mishkal_kolel", F.col("mishkal_kolel").cast("int"))
        )

        bad = F.col("mispar_rechev").isNull() | F.col("_corrupt_record").isNotNull()
        df = _quarantine(df, "off_road_vehicles", bad)
        df = df.drop("_corrupt_record")

        _write_silver(df, "off_road_vehicles")
        return df


def build_silver_disabled_tags(spark: SparkSession) -> DataFrame:
    with timed(LOG, "silver.disabled_tags"):
        df = _read_bronze(spark, "disabled_tags")
        df = _trim_strings(df)
        df = (
            df.withColumn("mispar_rechev", _pad_license("mispar_rechev"))
            .withColumn("issue_date", _parse_date("taarich_hafakat_tag"))
            .withColumn("sug_tav", F.col("sug_tav").cast("int"))
            .withColumn("issue_year", F.year("issue_date"))
            .drop("taarich_hafakat_tag")
        )
        bad = F.col("mispar_rechev").isNull() | F.col("issue_date").isNull() | F.col("_corrupt_record").isNotNull()
        df = _quarantine(df, "disabled_tags", bad)
        df = df.drop("_corrupt_record")
        _write_silver(df, "disabled_tags")
        return df


def build_silver_enriched(spark: SparkSession) -> DataFrame:
    """Join active_vehicles ← vehicle_models, then left-anti against off_road."""
    with timed(LOG, "silver.enriched"):
        active = spark.read.parquet(str(config.SILVER_DIR / "active_vehicles"))
        models = spark.read.parquet(str(config.SILVER_DIR / "vehicle_models"))
        offroad = spark.read.parquet(str(config.SILVER_DIR / "off_road_vehicles"))

        # Vehicle models (~100K rows) is borderline for broadcast; we keep it as a
        # regular join because per-row size after select is small and shuffle-join
        # behavior is the realistic production case students should see.
        models_slim = models.select(
            F.col("tozeret_cd"),
            F.col("degem_cd"),
            F.col("tozeret_eretz_nm").alias("manufacturer_country_he"),
            F.col("mispar_rechavim_pailim").alias("models_active_count"),
        ).dropDuplicates(["tozeret_cd", "degem_cd"])

        enriched = active.join(models_slim, on=["tozeret_cd", "degem_cd"], how="left")

        offroad_keys = offroad.select("mispar_rechev").dropDuplicates()
        enriched = enriched.join(
            offroad_keys.withColumn("_in_offroad", F.lit(True)),
            on="mispar_rechev",
            how="left",
        ).withColumn(
            "ever_off_roaded", F.coalesce(F.col("_in_offroad"), F.lit(False))
        ).drop("_in_offroad")

        _write_silver(enriched, "active_vehicles_enriched", partition_by=["shnat_yitzur"])
        return enriched


def run_all(spark: SparkSession) -> None:
    build_silver_vehicle_models(spark)
    build_silver_disabled_tags(spark)
    build_silver_off_road_vehicles(spark)
    build_silver_active_vehicles(spark)
    build_silver_enriched(spark)
