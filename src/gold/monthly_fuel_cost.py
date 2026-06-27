"""gold_monthly_fuel_cost_estimate — estimated NIS spent per month by fuel/region."""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ..utils import get_logger, timed
from ._io import read_reference, read_silver, write_gold

LOG = get_logger("gold")

LITERS_PER_VEHICLE_MONTH = 100  # ~1,250 km @ 8 L/100km


def build(spark: SparkSession) -> None:
    with timed(LOG, "gold.monthly_fuel_cost"):
        active = read_silver(spark, "active_vehicles_enriched")
        prices = read_reference(spark, "fuel_prices_monthly")
        manuf_country = read_reference(spark, "manufacturer_country")

        # Filter: only "live" registrations, only ICE/hybrid (electric uses different unit)
        fleet = active.where(
            F.col("ever_off_roaded") == F.lit(False)
        ).select(
            "tozeret_cd",
            "sug_delek_nm",
            "fuel_type_normalized",
        )

        # Broadcast both reference tables
        fleet = fleet.join(F.broadcast(manuf_country), on="tozeret_cd", how="left")

        fleet_counts = fleet.groupBy("region", "sug_delek_nm").agg(
            F.count("*").alias("vehicle_count")
        )

        # Cross-join with monthly prices keyed by sug_delek_nm
        priced = fleet_counts.join(
            F.broadcast(prices), on="sug_delek_nm", how="inner"
        )

        result = priced.withColumn(
            "est_total_nis",
            F.round(
                F.col("vehicle_count") * F.lit(LITERS_PER_VEHICLE_MONTH) * F.col("price_nis_per_liter"),
                2,
            ),
        ).select(
            "year_month",
            "region",
            "sug_delek_nm",
            "vehicle_count",
            "price_nis_per_liter",
            "est_total_nis",
        )

        write_gold(
            result.orderBy("year_month", "region", F.col("est_total_nis").desc()),
            "gold_monthly_fuel_cost_estimate",
            partition_by=["year_month"],
            num_files=1,
        )
