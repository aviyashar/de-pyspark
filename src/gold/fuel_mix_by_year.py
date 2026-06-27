"""gold_fuel_mix_yearly — fuel-type distribution per year with window pct."""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from ..utils import get_logger, timed
from ._io import read_silver, write_gold

LOG = get_logger("gold")


def build(spark: SparkSession) -> None:
    with timed(LOG, "gold.fuel_mix_yearly"):
        active = read_silver(spark, "active_vehicles").where(F.col("shnat_yitzur") >= 2010)

        per_year_fuel = active.groupBy("shnat_yitzur", "fuel_type_normalized").agg(
            F.count("*").alias("cnt")
        )

        w = Window.partitionBy("shnat_yitzur")
        with_pct = per_year_fuel.withColumn(
            "pct_of_year",
            F.round(F.col("cnt") * 100.0 / F.sum("cnt").over(w), 2),
        ).withColumn(
            "rank_in_year",
            F.dense_rank().over(w.orderBy(F.col("cnt").desc())),
        )

        write_gold(
            with_pct.orderBy("shnat_yitzur", F.col("cnt").desc()),
            "gold_fuel_mix_yearly",
            num_files=1,
        )
