"""gold_disabled_tags_summary — disabled tags joined to active vehicles + color groups."""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from ..utils import get_logger, timed
from ._io import read_reference, read_silver, write_gold

LOG = get_logger("gold")


def build(spark: SparkSession) -> None:
    with timed(LOG, "gold.disabled_tags_summary"):
        tags = read_silver(spark, "disabled_tags")
        active = read_silver(spark, "active_vehicles").select(
            "mispar_rechev", "tozeret_nm", "tzeva_rechev"
        )
        color_groups = read_reference(spark, "color_groups")

        # Join tags to active vehicle attributes
        joined = tags.join(active, on="mispar_rechev", how="left")

        # Broadcast: ~25 rows
        joined = joined.join(F.broadcast(color_groups), on="tzeva_rechev", how="left")

        agg = (
            joined.where(F.col("issue_year").isNotNull())
            .groupBy("issue_year", "color_group", "tozeret_nm")
            .agg(F.count("*").alias("tag_count"))
        )

        w = Window.partitionBy("issue_year").orderBy(F.col("tag_count").desc())
        agg = agg.withColumn("rank_in_year", F.rank().over(w))

        write_gold(
            agg.orderBy("issue_year", "rank_in_year"),
            "gold_disabled_tags_summary",
            partition_by=["issue_year"],
            num_files=1,
        )
