"""Интеграционные тесты: реальный Postgres, полный прогон load → transform → quality.

Запускаются только когда RUN_INTEGRATION_TESTS=1 (в CI поднимается сервис postgres).
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import pytest

from weather_elt.config import City
from weather_elt.extract import flatten_hourly
from weather_elt.load import apply_migrations, get_connection, load_raw
from weather_elt.quality import raise_on_failure, run_checks
from weather_elt.transform import transform

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION_TESTS") != "1",
    reason="нужен запущенный Postgres (RUN_INTEGRATION_TESTS=1)",
)

CITY = City("Kyiv", "UA", 50.4501, 30.5234)


def make_payload(hours: int = 24) -> dict:
    """Свежие синтетические данные, чтобы проверка freshness проходила."""
    start = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start -= timedelta(hours=hours - 1)
    times = [
        (start + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M") for i in range(hours)
    ]
    return {
        "hourly": {
            "time": times,
            "temperature_2m": [15.0 + i % 10 for i in range(hours)],
            "relative_humidity_2m": [60 + i % 30 for i in range(hours)],
            "wind_speed_10m": [1.0 + i % 5 for i in range(hours)],
            "precipitation": [0.0] * hours,
        }
    }


@pytest.fixture
def clean_db():
    with get_connection() as conn:
        apply_migrations(conn)
        with conn.cursor() as cur:
            cur.execute("TRUNCATE raw.weather_hourly")
    yield


def test_full_pipeline_passes_quality_checks(clean_db):
    records = flatten_hourly(CITY, make_payload())

    with get_connection() as conn:
        loaded = load_raw(conn, records)
        models = transform(conn)
        results = run_checks(conn)

    assert loaded == 24
    assert len(models) == 4
    raise_on_failure(results)


def test_reload_is_idempotent(clean_db):
    """Повторная загрузка тех же данных не должна плодить дубли."""
    records = flatten_hourly(CITY, make_payload())

    with get_connection() as conn:
        load_raw(conn, records)
        load_raw(conn, records)
        transform(conn)
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM marts.fct_weather_hourly")
            (row_count,) = cur.fetchone()

    assert row_count == 24


def test_invalid_temperature_is_filtered_in_staging(clean_db):
    payload = make_payload()
    payload["hourly"]["temperature_2m"][0] = 999.0  # битое значение от источника
    records = flatten_hourly(CITY, payload)

    with get_connection() as conn:
        load_raw(conn, records)
        transform(conn)
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM marts.fct_weather_hourly")
            (row_count,) = cur.fetchone()
        results = run_checks(conn)

    assert row_count == 23
    raise_on_failure(results)


def test_daily_aggregate_matches_hourly_facts(clean_db):
    records = flatten_hourly(CITY, make_payload())

    with get_connection() as conn:
        load_raw(conn, records)
        transform(conn)
        with conn.cursor() as cur:
            cur.execute("SELECT sum(hours_observed) FROM marts.agg_weather_daily")
            (total_hours,) = cur.fetchone()
            cur.execute("SELECT count(*) FROM marts.fct_weather_hourly")
            (fact_rows,) = cur.fetchone()

    assert total_hours == fact_rows
