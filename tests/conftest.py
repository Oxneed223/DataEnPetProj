"""Общие фикстуры для тестов."""

from __future__ import annotations

import pytest

from weather_elt.config import City


@pytest.fixture
def city() -> City:
    return City("Kyiv", "UA", 50.4501, 30.5234)


@pytest.fixture
def api_payload() -> dict:
    """Ответ Open-Meteo в колоночном формате (сокращён до трёх часов)."""
    return {
        "latitude": 50.45,
        "longitude": 30.52,
        "hourly": {
            "time": [
                "2026-08-01T00:00",
                "2026-08-01T01:00",
                "2026-08-01T02:00",
            ],
            "temperature_2m": [18.4, 17.9, 17.1],
            "relative_humidity_2m": [72, 75, 78],
            "wind_speed_10m": [2.1, 1.8, 1.5],
            "precipitation": [0.0, 0.0, 0.2],
        },
    }
