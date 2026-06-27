"""gold_vehicle_age_analysis — counts per ownership / age tier / fuel type."""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from ..utils import age_tier_udf, get_logger, timed
from ._io import read_silver, write_gold

LOG = get_logger("gold")


def build(spark: SparkSession) -> None:
    with timed(LOG, "gold.age_analysis"):
        active = read_silver(spark, "active_vehicles")

        with_tier = active.withColumn("age_tier", age_tier_udf(F.col("shnat_yitzur")))

        agg = with_tier.groupBy("baalut", "age_tier", "fuel_type_normalized").agg(
            F.count("*").alias("cnt"),
            F.avg(F.year(F.current_date()) - F.col("shnat_yitzur")).alias("avg_age_years"),
        )

        w = Window.partitionBy("baalut")
        agg = agg.withColumn(
            "pct_within_owner",
            F.round(F.col("cnt") * 100.0 / F.sum("cnt").over(w), 2),
        )

        write_gold(
            agg.orderBy("baalut", F.col("cnt").desc()),
            "gold_vehicle_age_analysis",
            partition_by=["baalut"],
            num_files=1,
        )
