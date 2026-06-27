"""End-to-end output verification — counts each layer + sample queries."""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import functions as F

from src import config
from src.utils import get_spark


def banner(title: str) -> None:
    print("\n" + "=" * 78)
    print(f"  {title}")
    print("=" * 78)


def main() -> None:
    spark = get_spark("verify")
    spark.sparkContext.setLogLevel("ERROR")

    # ---- counts per layer ----
    banner("BRONZE counts")
    for name in ("active_vehicles", "vehicle_models", "off_road_vehicles", "disabled_tags"):
        n = spark.read.parquet(str(config.BRONZE_DIR / name)).count()
        print(f"  bronze/{name:<22} rows = {n:>10,}")

    banner("SILVER counts")
    for name in (
        "active_vehicles",
        "vehicle_models",
        "off_road_vehicles",
        "disabled_tags",
        "active_vehicles_enriched",
    ):
        path = config.SILVER_DIR / name
        if path.exists():
            n = spark.read.parquet(str(path)).count()
            print(f"  silver/{name:<27} rows = {n:>10,}")

    quar = config.QUARANTINE_DIR
    if quar.exists():
        print("\n  Quarantine:")
        for sub in sorted(quar.iterdir()):
            if sub.is_dir():
                try:
                    n = spark.read.parquet(str(sub)).count()
                    print(f"    {sub.name:<25} rows = {n:>10,}")
                except Exception:
                    pass

    banner("GOLD counts + heads")
    for name in (
        "gold_fleet_by_manufacturer_year",
        "gold_fuel_mix_yearly",
        "gold_vehicle_age_analysis",
        "gold_disabled_tags_summary",
        "gold_monthly_fuel_cost_estimate",
    ):
        path = config.GOLD_DIR / name
        if not path.exists():
            print(f"  MISSING: {path}")
            continue
        df = spark.read.parquet(str(path))
        print(f"\n  gold/{name}  ({df.count():,} rows)")
        df.show(5, truncate=False)

    # ---- explain confirms BroadcastHashJoin ----
    banner("Explain plan — verifies broadcast join was chosen")
    explain_path = Path(config.LOGS_DIR / "explain_gold_fleet.txt")
    text = explain_path.read_text(encoding="utf-8") if explain_path.exists() else ""
    if "BroadcastHashJoin" in text:
        print("  ✓ BroadcastHashJoin found in logs/explain_gold_fleet.txt")
    else:
        print("  ✗ BroadcastHashJoin NOT found")
    print("\n--- first 400 chars ---")
    print(text[:400])

    # ---- sample analytic query on gold ----
    banner("Sample query — Top 10 manufacturers by fleet size")
    fleet = spark.read.parquet(str(config.GOLD_DIR / "gold_fleet_by_manufacturer_year"))
    (
        fleet.groupBy("tozeret_nm", "region")
        .agg(F.sum("vehicle_count").alias("total"))
        .orderBy(F.col("total").desc())
        .show(10, truncate=False)
    )

    spark.stop()
    print("\n✓ Verification complete.")


if __name__ == "__main__":
    main()
