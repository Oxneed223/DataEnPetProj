-- Три слоя хранилища: raw (как пришло), staging (очищено), marts (витрины).
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

-- Сырые почасовые наблюдения. Первичный ключ = гранулярность источника,
-- благодаря ему загрузка идемпотентна (ON CONFLICT DO UPDATE).
CREATE TABLE IF NOT EXISTS raw.weather_hourly (
    city             text        NOT NULL,
    country          text        NOT NULL,
    latitude         numeric(8, 4)  NOT NULL,
    longitude        numeric(8, 4)  NOT NULL,
    observed_at      timestamptz NOT NULL,
    temperature_c    numeric(5, 2),
    humidity_pct     numeric(5, 2),
    wind_speed_ms    numeric(5, 2),
    precipitation_mm numeric(6, 2),
    source           text        NOT NULL,
    ingested_at      timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_raw_weather_hourly PRIMARY KEY (city, observed_at)
);

CREATE INDEX IF NOT EXISTS ix_raw_weather_observed_at
    ON raw.weather_hourly (observed_at);
