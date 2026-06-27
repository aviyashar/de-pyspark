"""Project-wide paths and Spark configuration."""
from __future__ import annotations

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
REF_DIR = DATA_DIR / "reference"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
QUARANTINE_DIR = SILVER_DIR / "_quarantine"
LOGS_DIR = PROJECT_ROOT / "logs"

RAW_FILES = {
    "active_vehicles": RAW_DIR / "active_vehicles.csv",
    "vehicle_models": RAW_DIR / "vehicle_models.csv",
    "off_road_vehicles": RAW_DIR / "off_road_vehicles.csv",
    "disabled_tags": RAW_DIR / "disabled_tags.csv",
}

REF_FILES = {
    "manufacturer_country": REF_DIR / "manufacturer_country.csv",
    "fuel_prices_monthly": REF_DIR / "fuel_prices_monthly.csv",
    "color_groups": REF_DIR / "color_groups.csv",
}

ENCODINGS = {
    "active_vehicles": "ISO-8859-8",
    "vehicle_models": "ISO-8859-8",
    "off_road_vehicles": "UTF-8",
    "disabled_tags": "UTF-8",
}

SPARK_CONF = {
    "spark.sql.shuffle.partitions": "8",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
    "spark.sql.session.timeZone": "Asia/Jerusalem",
    "spark.driver.memory": "4g",
    "spark.sql.legacy.timeParserPolicy": "LEGACY",
}

APP_NAME = "il_vehicles_medallion"

DEV_SAMPLE_FRACTION: float | None = None
