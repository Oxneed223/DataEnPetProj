"""Transform: пересобираем staging и marts SQL-скриптами (ELT, вся логика в SQL)."""

from __future__ import annotations

import logging
from pathlib import Path

from psycopg2.extensions import connection as PGConnection

from .load import SQL_DIR, read_sql_files

logger = logging.getLogger(__name__)


def transform(conn: PGConnection, sql_dir: Path = SQL_DIR) -> list[str]:
    """Выполняет файлы transform_*.sql по порядку номеров в имени.

    Модели пересоздаются полностью (full refresh) — объём данных небольшой,
    зато результат детерминирован и не зависит от истории запусков.
    """
    executed: list[str] = []
    with conn.cursor() as cur:
        for path in read_sql_files("transform_", sql_dir):
            logger.info("Выполняю модель %s", path.name)
            cur.execute(path.read_text(encoding="utf-8"))
            executed.append(path.name)

    if not executed:
        raise FileNotFoundError(f"Не найдено ни одной модели transform_*.sql в {sql_dir}")

    return executed
