#!/usr/bin/env python3
"""Запуск пайплайна без Airflow — удобно для локальной проверки и CI.

python scripts/run_pipeline.py --days 3
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from weather_elt.extract import extract  # noqa: E402
from weather_elt.load import apply_migrations, get_connection, load_raw  # noqa: E402
from weather_elt.quality import raise_on_failure, run_checks  # noqa: E402
from weather_elt.transform import transform  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Локальный запуск weather ELT")
    parser.add_argument(
        "--days", type=int, default=2, help="сколько дней истории загрузить"
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)-8s %(name)s: %(message)s"
    )

    end_date = date.today()
    start_date = end_date - timedelta(days=args.days)

    records = extract(start_date, end_date)
    with get_connection() as conn:
        apply_migrations(conn)
        load_raw(conn, records)
        transform(conn)
        results = run_checks(conn)

    raise_on_failure(results)
    print(f"OK: {len(records)} строк, {len(results)} проверок пройдено")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
