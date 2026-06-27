"""gold_fleet_by_manufacturer_year — counts per region/country/manufacturer/year."""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ..utils import get_logger, timed
from ._io import read_reference, read_silver, write_gold

LOG = get_logger("gold")


def build(spark: SparkSession) -> None:
    with timed(LOG, "gold.fleet_by_manufacturer"):
        active = read_silver(spark, "active_vehicles_enriched")
        manuf_country = read_reference(spark, "manufacturer_country")

        # broadcast: 100 rows — explicit hint to verify in explain()
        joined = active.join(
            F.broadcast(manuf_country), on="tozeret_cd", how="left"
        )

        agg = (
            joined.groupBy(
                F.col("region"),
                F.col("country_en"),
                F.col("tozeret_nm"),
                F.col("shnat_yitzur"),
            )
            .agg(
                F.count("*").alias("vehicle_count"),
                F.sum(F.col("is_premium").cast("int")).alias("premium_count"),
                F.countDistinct("degem_cd").alias("distinct_models"),
            )
            .where(F.col("region").isNotNull())
            .orderBy(F.col("vehicle_count").desc())
        )

        write_gold(
            agg, "gold_fleet_by_manufacturer_year",
            partition_by=["region"], num_files=4,
        )
