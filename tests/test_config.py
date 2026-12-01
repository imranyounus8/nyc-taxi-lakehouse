import pytest

from taxi_lakehouse.config import parse_months


def test_parse_months_variants(base_config):
    assert parse_months("2023-03", base_config) == [(2023, 3)]
    assert parse_months("2023-02,2023-01", base_config) == [(2023, 1), (2023, 2)]
    assert parse_months("1-3", base_config) == [(2023, 1), (2023, 2), (2023, 3)]
    assert parse_months(None, base_config) == [(base_config.year, m) for m in base_config.months]


def test_parse_months_rejects_invalid(base_config):
    with pytest.raises(ValueError):
        parse_months("2023-13", base_config)
