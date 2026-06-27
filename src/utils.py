"""Shared utilities: Spark session, logging, UDFs, timing."""
from __future__ import annotations

import logging
import re
import time
from contextlib import contextmanager
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType

from . import config


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)

    fmt = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(name)s :: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    logger.addHandler(sh)

    config.LOGS_DIR.mkdir(parents=True, exist_ok=True)
    fh = logging.FileHandler(config.LOGS_DIR / "pipeline_run.log", encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)
    return logger


def get_spark(app_name: str = config.APP_NAME) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    for k, v in config.SPARK_CONF.items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


@contextmanager
def timed(logger: logging.Logger, stage: str):
    t0 = time.perf_counter()
    logger.info(f"{stage} :: started")
    try:
        yield
    finally:
        dt = time.perf_counter() - t0
        logger.info(f"{stage} :: completed in {dt:.2f}s")


# ---------------------------------------------------------------------------
# UDFs
# ---------------------------------------------------------------------------

_HYBRID_TOKENS = ("היבריד", "hybrid", "היברידי")
_ELECTRIC_TOKENS = ("חשמל", "חשמלי", "electric", "ev")
_DIESEL_TOKENS = ("דיזל", "סולר", "diesel")
_PETROL_TOKENS = ("בנזין", "petrol", "gasoline")
_LPG_TOKENS = ("גפם", "גפ\"מ", "lpg")


def _normalize_fuel(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    v = value.strip().lower()
    if not v:
        return None
    if any(tok in v for tok in _ELECTRIC_TOKENS) and not any(tok in v for tok in _HYBRID_TOKENS):
        return "ELECTRIC"
    if any(tok in v for tok in _HYBRID_TOKENS):
        return "HYBRID"
    if any(tok in v for tok in _DIESEL_TOKENS):
        return "DIESEL"
    if any(tok in v for tok in _PETROL_TOKENS):
        return "PETROL"
    if any(tok in v for tok in _LPG_TOKENS):
        return "LPG"
    return "OTHER"


normalize_fuel_udf = F.udf(_normalize_fuel, StringType())


def _age_tier(year_in: Optional[int], ref_year: int = 2026) -> Optional[str]:
    if year_in is None:
        return None
    try:
        age = ref_year - int(year_in)
    except (TypeError, ValueError):
        return None
    if age < 0:
        return None
    if age <= 3:
        return "NEW"
    if age <= 10:
        return "MID"
    if age <= 20:
        return "OLD"
    return "VINTAGE"


age_tier_udf = F.udf(_age_tier, StringType())


_VIN_PATTERN = re.compile(r"^[A-HJ-NPR-Z0-9]{17}$")


def _is_valid_vin(value: Optional[str]) -> Optional[bool]:
    if value is None:
        return None
    return bool(_VIN_PATTERN.match(value.strip().upper()))


is_valid_vin_udf = F.udf(_is_valid_vin, BooleanType())
