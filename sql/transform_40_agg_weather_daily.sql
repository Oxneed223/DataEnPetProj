-- Витрина для аналитики: дневные агрегаты по городам.
DROP TABLE IF EXISTS marts.agg_weather_daily;

CREATE TABLE marts.agg_weather_daily AS
SELECT
    f.city_id,
    d.city_name,
    d.country_code,
    f.observed_date,
    count(*)                                   AS hours_observed,
    round(avg(f.temperature_c), 2)             AS avg_temperature_c,
    min(f.temperature_c)                       AS min_temperature_c,
    max(f.temperature_c)                       AS max_temperature_c,
    round(avg(f.humidity_pct), 2)              AS avg_humidity_pct,
    round(max(f.wind_speed_ms), 2)             AS max_wind_speed_ms,
    round(sum(f.precipitation_mm), 2)          AS total_precipitation_mm,
    -- Полнота суток: 24 часа = 1.0. Полезно для мониторинга пропусков.
    round(count(*)::numeric / 24, 2)           AS day_completeness
FROM marts.fct_weather_hourly f
JOIN marts.dim_city d USING (city_id)
GROUP BY f.city_id, d.city_name, d.country_code, f.observed_date;

ALTER TABLE marts.agg_weather_daily
    ADD CONSTRAINT pk_agg_weather_daily PRIMARY KEY (city_id, observed_date);
