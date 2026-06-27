"""End-to-end orchestrator: bronze → silver → gold."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from .bronze import ingest as bronze
from .gold import (
    age_analysis,
    disabled_tags_summary,
    fleet_by_manufacturer,
    fuel_mix_by_year,
    monthly_fuel_cost,
)
from .silver import clean as silver
from .utils import get_logger, get_spark, timed
from . import config

LOG = get_logger("pipeline")

GOLD_BUILDERS = {
    "fleet_by_manufacturer": fleet_by_manufacturer.build,
    "fuel_mix_by_year": fuel_mix_by_year.build,
    "age_analysis": age_analysis.build,
    "disabled_tags_summary": disabled_tags_summary.build,
    "monthly_fuel_cost": monthly_fuel_cost.build,
}


def _explain_one_join(spark) -> None:
    """Dump an explain() of a broadcast-join Gold query for verification."""
    from pyspark.sql import functions as F

    active = spark.read.parquet(str(config.SILVER_DIR / "active_vehicles_enriched"))
    ref = (
        spark.read.option("header", True).option("inferSchema", True)
        .csv(str(config.REF_FILES["manufacturer_country"]))
    )
    joined = active.join(F.broadcast(ref), on="tozeret_cd", how="left")
    plan = joined._jdf.queryExecution().simpleString()

    out = Path(config.LOGS_DIR / "explain_gold_fleet.txt")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(plan, encoding="utf-8")
    LOG.info(f"wrote explain plan → {out}")


def run(layer: str, table: str | None) -> None:
    spark = get_spark()
    LOG.info(f"Spark version: {spark.version}")

    if layer in ("bronze", "all"):
        with timed(LOG, "LAYER bronze"):
            bronze.run_all(spark)

    if layer in ("silver", "all"):
        with timed(LOG, "LAYER silver"):
            silver.run_all(spark)

    if layer in ("gold", "all"):
        with timed(LOG, "LAYER gold"):
            if table:
                if table not in GOLD_BUILDERS:
                    raise SystemExit(f"unknown gold table: {table}")
                GOLD_BUILDERS[table](spark)
            else:
                for name, fn in GOLD_BUILDERS.items():
                    with timed(LOG, f"gold.{name}"):
                        fn(spark)
            _explain_one_join(spark)

    spark.stop()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="IL vehicles medallion pipeline")
    p.add_argument(
        "--layer", choices=["bronze", "silver", "gold", "all"], default="all"
    )
    p.add_argument(
        "--table",
        choices=list(GOLD_BUILDERS.keys()),
        default=None,
        help="Run only a single gold table (only with --layer gold).",
    )
    args = p.parse_args(argv)
    run(args.layer, args.table)
    return 0


if __name__ == "__main__":
    sys.exit(main())
