# IL Vehicles — PySpark Medallion Pipeline

Batch PySpark pipeline over Israeli public vehicle registry data (data.gov.il), implementing the **Bronze → Silver → Gold** medallion architecture.

This repo serves both as a **student exercise** (see [`TASK.md`](TASK.md), Hebrew, ~5–6h) **and** a complete **reference solution** under `src/`.

---

## What's in the box

```
de-pyspark/
├── TASK.md                       # Student assignment (Hebrew, phased)
├── README.md                     # This file
├── requirements.txt
├── data/
│   ├── raw/                      # Symlinks to the 4 source CSVs (renamed)
│   ├── reference/                # 3 small CSVs designed for broadcast joins
│   ├── bronze/  silver/  gold/   # Generated Parquet output
├── src/
│   ├── config.py                 # Paths, Spark conf
│   ├── utils.py                  # Spark session, logger, UDFs, timing
│   ├── bronze/
│   │   ├── schemas.py            # Explicit StructTypes per dataset
│   │   └── ingest.py             # Raw CSV → Parquet (+ ingest metadata)
│   ├── silver/clean.py           # Cleaning, casting, dedup, quarantine, joins
│   ├── gold/
│   │   ├── fleet_by_manufacturer.py
│   │   ├── fuel_mix_by_year.py
│   │   ├── age_analysis.py
│   │   ├── disabled_tags_summary.py
│   │   └── monthly_fuel_cost.py
│   └── pipeline.py               # Orchestrator (CLI)
├── tests/test_udfs.py            # pytest unit tests for UDF logic
└── notebooks/exploration.py      # Phase 1 exploration helper
```

## Datasets

| Logical name        | Source file                   | Rows  | Encoding      |
|---------------------|-------------------------------|-------|---------------|
| `active_vehicles`   | `053cea08-…csv`               | 4.1M  | ISO-8859-8    |
| `vehicle_models`    | `5e87a7a1-…csv`               | 100K  | ISO-8859-8    |
| `off_road_vehicles` | `851ecab1-…csv`               | 1.2M  | UTF-8         |
| `disabled_tags`     | `c8b9f9c8-…csv`               | 690K  | UTF-8         |

Plus three small reference tables we added under `data/reference/` to enable broadcast joins:
- `manufacturer_country.csv` — manufacturer code → country, region, premium flag
- `fuel_prices_monthly.csv` — monthly NIS/liter per fuel type (2024-01 → 2026-06)
- `color_groups.csv` — Hebrew color names → group (light / dark / colored)

## PySpark features demonstrated

- **Medallion architecture** — three physical Parquet layers
- **Explicit schemas** — no `inferSchema` on the 4M-row file
- **Joins** — regular hash join (active ⨝ models), left-anti (off-road check), 2 broadcast joins
- **UDFs** — `normalize_fuel`, `age_tier`, `is_valid_vin` (all NULL-safe, typed)
- **Window functions** — `row_number` for dedup, `dense_rank`, percent-of-window
- **Optimization** — `F.broadcast`, `coalesce`, `partitionBy`, `cache`, Kryo serializer, AQE
- **Data quality** — quarantine sink for corrupt rows, deterministic dedup
- **Logging** — Python logging + per-stage timing context manager

## How to run

> **Python version:** PySpark 3.5 supports Python 3.8–3.11. Do **not** use Python 3.12+ — cloudpickle bundled with Spark 3.5 hits a stack-overflow when serializing UDFs. On macOS: `brew install python@3.11 openjdk@17`.
>
> **Worker Python:** if your shell `python3` differs from the venv, also set `PYSPARK_PYTHON` to the venv's python so executors match the driver.

```bash
# create venv with Python 3.11
/opt/homebrew/opt/python@3.11/bin/python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# point Spark at the JVM + venv python
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
export PYSPARK_PYTHON="$(pwd)/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"

# full end-to-end
python -m src.pipeline --layer all

# step by step
python -m src.pipeline --layer bronze
python -m src.pipeline --layer silver
python -m src.pipeline --layer gold

# one gold table
python -m src.pipeline --layer gold --table fleet_by_manufacturer

# tests
pytest tests/ -v
```

Logs land in `logs/pipeline_run.log`. A `BroadcastHashJoin` plan dump is written to `logs/explain_gold_fleet.txt` after a Gold run.

## Dev mode

To work on a small slice while iterating, set `DEV_SAMPLE_FRACTION = 0.05` in `src/config.py` — it samples the 4M-row active table to ~200K rows. Reset to `None` before final runs.

## License

Source data: data.gov.il, Israel Ministry of Transport, public domain.
Code: MIT.
