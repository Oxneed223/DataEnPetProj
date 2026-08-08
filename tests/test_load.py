"""Тесты шага load: порядок колонок и обнаружение SQL-файлов."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from weather_elt.load import RAW_COLUMNS, SQL_DIR, read_sql_files, to_rows


@pytest.fixture
def record() -> dict:
    return {
        "city": "Kyiv",
        "country": "UA",
        "latitude": 50.4501,
        "longitude": 30.5234,
        "observed_at": datetime(2026, 8, 1, tzinfo=timezone.utc),
        "temperature_c": 18.4,
        "humidity_pct": 72,
        "wind_speed_ms": 2.1,
        "precipitation_mm": 0.0,
        "source": "open-meteo",
        "ingested_at": datetime(2026, 8, 1, 3, tzinfo=timezone.utc),
    }


def test_to_rows_follows_column_order(record):
    (row,) = to_rows([record])

    assert len(row) == len(RAW_COLUMNS)
    assert row[RAW_COLUMNS.index("city")] == "Kyiv"
    assert row[RAW_COLUMNS.index("temperature_c")] == 18.4


def test_to_rows_handles_empty_input():
    assert to_rows([]) == []


def test_ddl_files_are_discovered():
    names = [path.name for path in read_sql_files("ddl_", SQL_DIR)]

    assert names == ["ddl_00_schemas.sql"]


def test_transform_files_run_in_numeric_order():
    """Порядок важен: staging -> dim -> fct -> agg."""
    names = [path.name for path in read_sql_files("transform_", SQL_DIR)]

    assert names == [
        "transform_10_stg_weather_hourly.sql",
        "transform_20_dim_city.sql",
        "transform_30_fct_weather_hourly.sql",
        "transform_40_agg_weather_daily.sql",
    ]
