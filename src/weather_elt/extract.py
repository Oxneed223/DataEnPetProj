"""Extract: забираем почасовую погоду из Open-Meteo (публичный API, без ключа)."""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable, Sequence
from datetime import date, datetime, timezone
from typing import Any

import requests

from .config import CITIES, City

logger = logging.getLogger(__name__)

API_URL = "https://api.open-meteo.com/v1/forecast"
SOURCE = "open-meteo"

HOURLY_VARIABLES: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "wind_speed_10m",
    "precipitation",
)

# Как поле API называется в нашей модели данных.
COLUMN_MAP: dict[str, str] = {
    "temperature_2m": "temperature_c",
    "relative_humidity_2m": "humidity_pct",
    "wind_speed_10m": "wind_speed_ms",
    "precipitation": "precipitation_mm",
}


class ExtractError(RuntimeError):
    """Не удалось получить данные из источника."""


def fetch_city_weather(
    city: City,
    start_date: date,
    end_date: date,
    *,
    session: requests.Session | None = None,
    retries: int = 3,
    backoff: float = 2.0,
    timeout: int = 30,
) -> dict[str, Any]:
    """Запрашивает сырой JSON по одному городу с ретраями и экспоненциальным бэкоффом."""
    params = {
        "latitude": city.latitude,
        "longitude": city.longitude,
        "hourly": ",".join(HOURLY_VARIABLES),
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "timezone": "UTC",
        "wind_speed_unit": "ms",
    }
    http = session or requests.Session()

    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            response = http.get(API_URL, params=params, timeout=timeout)
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:  # сеть, 5xx, таймаут
            last_error = exc
            logger.warning(
                "Попытка %s/%s для %s не удалась: %s", attempt, retries, city.name, exc
            )
            if attempt < retries:
                time.sleep(backoff**attempt)

    raise ExtractError(f"Не удалось получить данные для {city.name}") from last_error


def flatten_hourly(city: City, payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Превращает колоночный ответ API в плоские построчные записи.

    Open-Meteo отдаёт данные колонками: {"time": [...], "temperature_2m": [...]}.
    В хранилище нам нужны строки, поэтому транспонируем и валидируем длины массивов.
    """
    hourly = payload.get("hourly") or {}
    timestamps: Sequence[str] = hourly.get("time") or []
    if not timestamps:
        logger.warning("Пустой ответ API для %s", city.name)
        return []

    for variable in HOURLY_VARIABLES:
        values = hourly.get(variable)
        if values is None:
            raise ExtractError(f"В ответе для {city.name} нет поля {variable}")
        if len(values) != len(timestamps):
            raise ExtractError(
                f"Длина {variable} ({len(values)}) не совпадает с time "
                f"({len(timestamps)}) для {city.name}"
            )

    ingested_at = datetime.now(timezone.utc)
    records: list[dict[str, Any]] = []
    for idx, raw_ts in enumerate(timestamps):
        record: dict[str, Any] = {
            "city": city.name,
            "country": city.country,
            "latitude": city.latitude,
            "longitude": city.longitude,
            "observed_at": datetime.fromisoformat(raw_ts).replace(tzinfo=timezone.utc),
            "source": SOURCE,
            "ingested_at": ingested_at,
        }
        for variable, column in COLUMN_MAP.items():
            record[column] = hourly[variable][idx]
        records.append(record)

    return records


def extract(
    start_date: date,
    end_date: date,
    cities: Iterable[City] = CITIES,
    *,
    session: requests.Session | None = None,
) -> list[dict[str, Any]]:
    """Полный шаг extract: обходит все города и возвращает плоские записи."""
    http = session or requests.Session()
    records: list[dict[str, Any]] = []
    for city in cities:
        payload = fetch_city_weather(city, start_date, end_date, session=http)
        city_records = flatten_hourly(city, payload)
        logger.info("%s: получено %s строк", city.name, len(city_records))
        records.extend(city_records)
    return records
