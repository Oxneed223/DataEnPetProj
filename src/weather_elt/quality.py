"""Data quality: набор SQL-проверок, которые роняют пайплайн при плохих данных."""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from psycopg2.extensions import connection as PGConnection

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Check:
    """Одна проверка: SQL возвращает одно число, predicate решает — ок или нет."""

    name: str
    sql: str
    predicate: Callable[[float], bool]
    description: str


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    observed: float
    description: str

    def __str__(self) -> str:
        status = "PASS" if self.passed else "FAIL"
        return f"[{status}] {self.name}: observed={self.observed} ({self.description})"


class DataQualityError(AssertionError):
    """Хотя бы одна проверка качества не прошла."""


CHECKS: tuple[Check, ...] = (
    Check(
        name="fct_not_empty",
        sql="SELECT count(*) FROM marts.fct_weather_hourly",
        predicate=lambda value: value > 0,
        description="витрина фактов не должна быть пустой",
    ),
    Check(
        name="no_duplicate_grain",
        sql="""
            SELECT count(*) FROM (
                SELECT city_id, observed_at
                FROM marts.fct_weather_hourly
                GROUP BY city_id, observed_at
                HAVING count(*) > 1
            ) AS dupes
        """,
        predicate=lambda value: value == 0,
        description="гранулярность (city_id, observed_at) должна быть уникальной",
    ),
    Check(
        name="temperature_not_null",
        sql="""
            SELECT count(*) FROM marts.fct_weather_hourly
            WHERE temperature_c IS NULL
        """,
        predicate=lambda value: value == 0,
        description="температура не должна быть NULL",
    ),
    Check(
        name="temperature_in_range",
        sql="""
            SELECT count(*) FROM marts.fct_weather_hourly
            WHERE temperature_c NOT BETWEEN -70 AND 60
        """,
        predicate=lambda value: value == 0,
        description="температура должна быть в физически возможном диапазоне",
    ),
    Check(
        name="humidity_in_range",
        sql="""
            SELECT count(*) FROM marts.fct_weather_hourly
            WHERE humidity_pct NOT BETWEEN 0 AND 100
        """,
        predicate=lambda value: value == 0,
        description="влажность должна быть в диапазоне 0..100%",
    ),
    Check(
        name="no_orphan_city_id",
        sql="""
            SELECT count(*)
            FROM marts.fct_weather_hourly f
            LEFT JOIN marts.dim_city d USING (city_id)
            WHERE d.city_id IS NULL
        """,
        predicate=lambda value: value == 0,
        description="все city_id из фактов должны существовать в измерении",
    ),
    Check(
        name="freshness_under_48h",
        sql="""
            SELECT COALESCE(
                EXTRACT(EPOCH FROM (now() - max(observed_at))) / 3600,
                999
            )
            FROM marts.fct_weather_hourly
        """,
        predicate=lambda value: value < 48,
        description="самое свежее наблюдение не старше 48 часов",
    ),
)


def run_checks(conn: PGConnection, checks: Sequence[Check] = CHECKS) -> list[CheckResult]:
    """Выполняет все проверки и возвращает результаты (без исключений)."""
    results: list[CheckResult] = []
    with conn.cursor() as cur:
        for check in checks:
            cur.execute(check.sql)
            row = cur.fetchone()
            observed = float(row[0]) if row and row[0] is not None else 0.0
            result = CheckResult(
                name=check.name,
                passed=check.predicate(observed),
                observed=observed,
                description=check.description,
            )
            logger.info("%s", result)
            results.append(result)
    return results


def raise_on_failure(results: Sequence[CheckResult]) -> None:
    """Бросает DataQualityError, если хотя бы одна проверка упала."""
    failed = [result for result in results if not result.passed]
    if failed:
        details = "\n".join(str(result) for result in failed)
        raise DataQualityError(f"Провалено проверок: {len(failed)}\n{details}")
