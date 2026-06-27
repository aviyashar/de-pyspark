"""Phase 1 — quick exploration script.

Run with:
    python -m notebooks.exploration
"""
from __future__ import annotations

from pyspark.sql import functions as F

from src.config import RAW_FILES, ENCODINGS
from src.utils import get_spark


def main() -> None:
    spark = get_spark("exploration")

    for name, path in RAW_FILES.items():
        print(f"\n=== {name} ({path.name}) ===")
        df = (
            spark.read.option("header", True)
            .option("delimiter", "|")
            .option("quote", '"')
            .option("encoding", ENCODINGS[name])
            .csv(str(path))
        )
        print(f"columns ({len(df.columns)}): {df.columns}")
        df.show(5, truncate=40, vertical=False)
        n = df.count()
        print(f"rows: {n:,}")

        if "mispar_rechev" in df.columns:
            distinct = df.select(F.col("mispar_rechev")).distinct().count()
            print(f"distinct mispar_rechev: {distinct:,} (dup rate ≈ {1 - distinct/n:.2%})")

    spark.stop()


if __name__ == "__main__":
    main()
