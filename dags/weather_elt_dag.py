"""Airflow DAG: ежедневный ELT погодных данных Open-Meteo → Postgres."""

from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task

# Делаем пакет weather_elt импортируемым внутри контейнера Airflow.
SRC_PATH = Path(__file__).resolve().parents[1] / "src"
if str(SRC_PATH) not in sys.path:
    sys.path.insert(0, str(SRC_PATH))

from weather_elt import extract as extract_module  # noqa: E402
from weather_elt import load as load_module  # noqa: E402
from weather_elt import quality as quality_module  # noqa: E402
from weather_elt import transform as transform_module  # noqa: E402

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


@dag(
    dag_id="weather_elt",
    description="Open-Meteo → Postgres: raw → staging → marts + data quality",
    schedule="0 3 * * *",  # каждый день в 03:00 UTC
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["elt", "weather", "postgres"],
)
def weather_elt():
    @task
    def extract_and_load(data_interval_end: datetime | None = None) -> int:
        """Тянет данные за окно запуска и пишет их в raw (идемпотентно)."""
        end_date = (data_interval_end or pendulum.now("UTC")).date()
        start_date = end_date - timedelta(days=1)
        logger.info("Окно загрузки: %s .. %s", start_date, end_date)

        records = extract_module.extract(start_date, end_date)
        with load_module.get_connection() as conn:
            load_module.apply_migrations(conn)
            return load_module.load_raw(conn, records)

    @task
    def build_models(loaded_rows: int) -> list[str]:
        """Пересобирает staging и marts."""
        logger.info("Строю модели после загрузки %s строк", loaded_rows)
        with load_module.get_connection() as conn:
            return transform_module.transform(conn)

    @task
    def data_quality(models: list[str]) -> list[str]:
        """Гоняет проверки качества. Падение таска = плохие данные в витрине."""
        logger.info("Проверяю качество после моделей: %s", models)
        with load_module.get_connection() as conn:
            results = quality_module.run_checks(conn)
        quality_module.raise_on_failure(results)
        return [result.name for result in results]

    data_quality(build_models(extract_and_load()))


dag_instance = weather_elt()
