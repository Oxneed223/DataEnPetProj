-- Таблица фактов: одна строка = один город × один час.
DROP TABLE IF EXISTS marts.fct_weather_hourly;

CREATE TABLE marts.fct_weather_hourly AS
SELECT
    s.city_id,
    s.observed_at,
    s.observed_date,
    s.observed_hour,
    s.temperature_c,
    s.humidity_pct,
    s.wind_speed_ms,
    s.precipitation_mm,
    -- Ощущаемая температура (упрощённый wind chill) — пример производной метрики.
    round(
        s.temperature_c - 0.7 * COALESCE(s.wind_speed_ms, 0),
        2
    )::numeric(5, 2) AS feels_like_c,
    s.source,
    s.ingested_at
FROM staging.stg_weather_hourly s
JOIN marts.dim_city d USING (city_id);

ALTER TABLE marts.fct_weather_hourly
    ADD CONSTRAINT pk_fct_weather_hourly PRIMARY KEY (city_id, observed_at);

CREATE INDEX ix_fct_weather_observed_date
    ON marts.fct_weather_hourly (observed_date);
