"""Load: идемпотентная запись сырых записей в Postgres (слой raw)."""

from __future__ import annotations

import logging
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import psycopg2
from psycopg2.extensions import connection as PGConnection
from psycopg2.extras import execute_values

from .config import PostgresConfig

logger = logging.getLogger(__name__)

SQL_DIR = Path(__file__).resolve().parents[2] / "sql"

RAW_COLUMNS: tuple[str, ...] = (
    "city",
    "country",
    "latitude",
    "longitude",
    "observed_at",
    "temperature_c",
    "humidity_pct",
    "wind_speed_ms",
    "precipitation_mm",
    "source",
    "ingested_at",
)

# ON CONFLICT делает загрузку идемпотентной: повторный запуск DAG за ту же дату
# не создаёт дублей, а обновляет значения (источник может уточнять прогноз).
INSERT_SQL = f"""
INSERT INTO raw.weather_hourly ({", ".join(RAW_COLUMNS)})
VALUES %s
ON CONFLICT (city, observed_at) DO UPDATE SET
    temperature_c    = EXCLUDED.temperature_c,
    humidity_pct     = EXCLUDED.humidity_pct,
    wind_speed_ms    = EXCLUDED.wind_speed_ms,
    precipitation_mm = EXCLUDED.precipitation_mm,
    ingested_at      = EXCLUDED.ingested_at
"""


@contextmanager
def get_connection(config: PostgresConfig | None = None) -> Iterator[PGConnection]:
    """Контекстный менеджер подключения: коммит при успехе, откат при ошибке."""
    cfg = config or PostgresConfig.from_env()
    conn = psycopg2.connect(cfg.dsn)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def read_sql_files(prefix: str, sql_dir: Path = SQL_DIR) -> list[Path]:
    """Возвращает .sql файлы с заданным префиксом в порядке имён (00_, 10_, 20_...)."""
    return sorted(sql_dir.glob(f"{prefix}*.sql"))


def apply_migrations(conn: PGConnection, sql_dir: Path = SQL_DIR) -> list[str]:
    """Накатывает DDL (файлы ddl_*.sql). Все скрипты идемпотентны (IF NOT EXISTS)."""
    applied: list[str] = []
    with conn.cursor() as cur:
        for path in read_sql_files("ddl_", sql_dir):
            logger.info("Применяю миграцию %s", path.name)
            cur.execute(path.read_text(encoding="utf-8"))
            applied.append(path.name)
    return applied


def to_rows(records: Sequence[dict[str, Any]]) -> list[tuple[Any, ...]]:
    """Разворачивает словари в кортежи в порядке RAW_COLUMNS."""
    return [tuple(record[column] for column in RAW_COLUMNS) for record in records]


def load_raw(conn: PGConnection, records: Sequence[dict[str, Any]]) -> int:
    """Пишет записи в raw.weather_hourly батчами. Возвращает число обработанных строк."""
    if not records:
        logger.warning("Нечего загружать: пустой список записей")
        return 0

    rows = to_rows(records)
    with conn.cursor() as cur:
        execute_values(cur, INSERT_SQL, rows, page_size=1000)
    logger.info("Загружено %s строк в raw.weather_hourly", len(rows))
    return len(rows)
