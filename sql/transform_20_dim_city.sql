-- Измерение городов (звезда: dim_city + fct_weather_hourly).
DROP TABLE IF EXISTS marts.dim_city CASCADE;

CREATE TABLE marts.dim_city AS
SELECT DISTINCT ON (city_id)
    city_id,
    city_name,
    country_code,
    latitude,
    longitude
FROM staging.stg_weather_hourly
ORDER BY city_id, observed_at DESC;

ALTER TABLE marts.dim_city
    ADD CONSTRAINT pk_dim_city PRIMARY KEY (city_id);
