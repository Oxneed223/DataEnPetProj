"""Тесты шага extract: парсинг ответа API, обработка ошибок, ретраи."""

from __future__ import annotations

from datetime import date, timezone

import pytest
import responses

from weather_elt.extract import (
    API_URL,
    ExtractError,
    extract,
    fetch_city_weather,
    flatten_hourly,
)


def test_flatten_hourly_transposes_columns_to_rows(city, api_payload):
    records = flatten_hourly(city, api_payload)

    assert len(records) == 3
    first = records[0]
    assert first["city"] == "Kyiv"
    assert first["country"] == "UA"
    assert first["temperature_c"] == 18.4
    assert first["humidity_pct"] == 72
    assert first["wind_speed_ms"] == 2.1
    assert first["precipitation_mm"] == 0.0
    assert first["source"] == "open-meteo"


def test_flatten_hourly_marks_timestamps_as_utc(city, api_payload):
    records = flatten_hourly(city, api_payload)

    observed_at = records[0]["observed_at"]
    assert observed_at.tzinfo == timezone.utc
    assert observed_at.hour == 0


def test_flatten_hourly_returns_empty_list_when_no_data(city):
    assert flatten_hourly(city, {"hourly": {"time": []}}) == []


def test_flatten_hourly_rejects_missing_variable(city, api_payload):
    del api_payload["hourly"]["temperature_2m"]

    with pytest.raises(ExtractError, match="нет поля temperature_2m"):
        flatten_hourly(city, api_payload)


def test_flatten_hourly_rejects_ragged_arrays(city, api_payload):
    """Битый ответ (массивы разной длины) не должен молча портить данные."""
    api_payload["hourly"]["temperature_2m"] = [18.4]

    with pytest.raises(ExtractError, match="не совпадает"):
        flatten_hourly(city, api_payload)


@responses.activate
def test_fetch_city_weather_returns_json(city, api_payload):
    responses.add(responses.GET, API_URL, json=api_payload, status=200)

    result = fetch_city_weather(city, date(2026, 8, 1), date(2026, 8, 1))

    assert result == api_payload
    assert len(responses.calls) == 1


@responses.activate
def test_fetch_city_weather_retries_then_succeeds(city, api_payload):
    responses.add(responses.GET, API_URL, json={"error": True}, status=500)
    responses.add(responses.GET, API_URL, json=api_payload, status=200)

    result = fetch_city_weather(
        city, date(2026, 8, 1), date(2026, 8, 1), retries=2, backoff=1.0
    )

    assert result == api_payload
    assert len(responses.calls) == 2


@responses.activate
def test_fetch_city_weather_raises_after_all_retries(city):
    responses.add(responses.GET, API_URL, json={}, status=503)

    with pytest.raises(ExtractError, match="Kyiv"):
        fetch_city_weather(
            city, date(2026, 8, 1), date(2026, 8, 1), retries=2, backoff=1.0
        )


@responses.activate
def test_extract_iterates_over_all_cities(city, api_payload):
    responses.add(responses.GET, API_URL, json=api_payload, status=200)
    cities = (city, city)

    records = extract(date(2026, 8, 1), date(2026, 8, 1), cities=cities)

    assert len(records) == 6
