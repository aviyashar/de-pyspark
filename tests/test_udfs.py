"""Unit tests for plain-Python UDF logic (no Spark needed)."""
from src.utils import _age_tier, _is_valid_vin, _normalize_fuel


class TestNormalizeFuel:
    def test_hebrew_petrol(self):
        assert _normalize_fuel("בנזין") == "PETROL"

    def test_hebrew_diesel(self):
        assert _normalize_fuel("דיזל") == "DIESEL"

    def test_hebrew_electric(self):
        assert _normalize_fuel("חשמל") == "ELECTRIC"

    def test_hybrid(self):
        assert _normalize_fuel("היבריד חשמלי") == "HYBRID"

    def test_lpg(self):
        assert _normalize_fuel("גפם") == "LPG"

    def test_none(self):
        assert _normalize_fuel(None) is None

    def test_empty(self):
        assert _normalize_fuel("   ") is None

    def test_unknown(self):
        assert _normalize_fuel("nuclear fusion") == "OTHER"


class TestAgeTier:
    def test_new(self):
        assert _age_tier(2024, ref_year=2026) == "NEW"

    def test_mid(self):
        assert _age_tier(2018, ref_year=2026) == "MID"

    def test_old(self):
        assert _age_tier(2010, ref_year=2026) == "OLD"

    def test_vintage(self):
        assert _age_tier(2000, ref_year=2026) == "VINTAGE"

    def test_future(self):
        assert _age_tier(2030, ref_year=2026) is None

    def test_none(self):
        assert _age_tier(None) is None

    def test_string_year(self):
        assert _age_tier("not a year") is None


class TestVin:
    def test_valid(self):
        assert _is_valid_vin("WBA3A5G50DNP30000") is True

    def test_invalid_short(self):
        assert _is_valid_vin("ABC123") is False

    def test_invalid_chars(self):
        assert _is_valid_vin("WBA3A5G50DNP3000I") is False  # I not allowed

    def test_none(self):
        assert _is_valid_vin(None) is None
