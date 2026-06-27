"""Explicit Bronze schemas. All columns start as StringType; casts happen in Silver."""
from pyspark.sql.types import StringType, StructField, StructType


def _all_strings(*names: str) -> StructType:
    return StructType([StructField(n, StringType(), True) for n in names])


ACTIVE_VEHICLES_SCHEMA = _all_strings(
    "mispar_rechev", "tozeret_cd", "sug_degem", "tozeret_nm", "degem_cd",
    "degem_nm", "ramat_gimur", "ramat_eivzur_betihuty", "kvutzat_zihum",
    "shnat_yitzur", "degem_manoa", "mivchan_acharon_dt", "tokef_dt",
    "baalut", "misgeret", "tzeva_cd", "tzeva_rechev", "zmig_kidmi",
    "zmig_ahori", "sug_delek_nm", "horaat_rishum", "moed_aliya_lakvish",
    "kinuy_mishari",
)

VEHICLE_MODELS_SCHEMA = _all_strings(
    "sug_degem", "tozeret_cd", "tozeret_nm", "tozeret_eretz_nm", "tozar",
    "degem_cd", "degem_nm", "shnat_yitzur", "mispar_rechavim_pailim",
    "mispar_rechavim_le_pailim", "kinuy_mishari",
)

OFF_ROAD_VEHICLES_SCHEMA = _all_strings(
    "mispar_rechev", "tozeret_cd", "tozeret_nm", "degem_cd", "degem_nm",
    "sug_rechev_cd", "sug_rechev_nm", "moed_aliya_lakvish", "bitul_dt",
    "misgeret", "tozar_manoa", "degem_manoa", "mispar_manoa", "mishkal_kolel",
    "ramat_gimur", "ramat_eivzur_betihuty", "kvutzat_zihum", "shnat_yitzur",
    "baalut", "tzeva_rechev", "zmig_kidmi", "zmig_ahori", "sug_delek_nm",
    "horaat_rishum", "kinuy_mishari",
)

DISABLED_TAGS_SCHEMA = StructType([
    StructField("MISPAR RECHEV", StringType(), True),
    StructField("TAARICH HAFAKAT TAG", StringType(), True),
    StructField("SUG TAV", StringType(), True),
])
