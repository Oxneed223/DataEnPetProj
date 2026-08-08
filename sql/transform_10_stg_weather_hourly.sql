-- Staging: типизация, дедупликация и отсев физически невозможных значений.
DROP TABLE IF EXISTS staging.stg_weather_hourly;

CREATE TABLE staging.stg_weather_hourly AS
WITH deduplicated AS (
    -- Если источник прислал строку повторно, берём самую свежую по ingested_at.
    SELECT
        *,
        row_number() OVER (
            PARTITION BY city, observed_at
            ORDER BY ingested_at DESC
        ) AS rn
    FROM raw.weather_hourly
)
SELECT
    lower(replace(city, ' ', '_'))            AS city_id,
    city                                      AS city_name,
    country                                   AS country_code,
    latitude,
    longitude,
    observed_at,
    (observed_at AT TIME ZONE 'UTC')::date    AS observed_date,
    -- Явный UTC: без AT TIME ZONE час зависел бы от таймзоны сессии.
    extract(hour FROM observed_at AT TIME ZONE 'UTC')::smallint AS observed_hour,
    temperature_c,
    humidity_pct,
    wind_speed_ms,
    precipitation_mm,
    source,
    ingested_at
FROM deduplicated
WHERE rn = 1
  AND temperature_c IS NOT NULL
  AND temperature_c BETWEEN -70 AND 60
  AND (humidity_pct IS NULL OR humidity_pct BETWEEN 0 AND 100);

ALTER TABLE staging.stg_weather_hourly
    ADD CONSTRAINT pk_stg_weather_hourly PRIMARY KEY (city_id, observed_at);
