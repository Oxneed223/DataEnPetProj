# weather-elt-pipeline

**English** · [Українська](README.uk.md) · [Русский](README.ru.md)

ELT pipeline for weather data: **Open-Meteo API → PostgreSQL → marts**, orchestrated with **Apache Airflow**, with data quality checks and CI.

The project demonstrates the everyday loop of a Data Engineer: incremental and **idempotent** loading, a layered warehouse (raw → staging → marts), tests and an automated CI run.

![CI](https://github.com/Oxneed223/DataEnPetProj/actions/workflows/ci.yml/badge.svg)

---

## Architecture

<p align="center">
  <img src="docs/architecture.svg" alt="Data flow: Open-Meteo API to raw, staging, marts and data quality checks" width="100%">
</p>

<p align="center">
  <a href="https://oxneed223.github.io/DataEnPetProj/"><b>→ Open the interactive diagram</b></a> — click any block to see what it does
</p>

<details>
<summary><b>Open-Meteo API</b> — source</summary>

A free public weather API that needs no key. The pipeline pulls hourly temperature, humidity, wind speed and precipitation for six European cities.

- 6 cities × 24 hours ≈ 144 rows per day
- Requests are made with retries and exponential backoff
- The response is column-oriented and gets transposed into rows

</details>

<details>
<summary><b>extract.py</b> — HTTP client and parser</summary>

Validates the shape of the response before anything reaches the database.

- Fails loudly if a variable is missing or arrays have mismatched lengths
- Every timestamp is explicitly marked as UTC
- Returns flat dictionaries ready to be inserted

</details>

<details>
<summary><b>raw.weather_hourly</b> — landing zone</summary>

Data is stored exactly as it arrived, plus ingestion metadata.

- Primary key `(city, observed_at)` mirrors the source grain
- `ON CONFLICT DO UPDATE` makes reloads idempotent
- Transformations never write back into this layer

</details>

<details>
<summary><b>staging.stg_weather_hourly</b> — cleaning layer</summary>

Typing, deduplication and filtering out physically impossible values.

- Duplicates are resolved by keeping the freshest `ingested_at`
- Rows with temperature outside −70…60 °C are dropped
- Adds `observed_date` and `observed_hour` derived in explicit UTC

</details>

<details>
<summary><b>marts.dim_city</b> — city dimension</summary>

One row per city with its coordinates.

- `DISTINCT ON` keeps the most recent attributes for each city
- `city_id` is a stable slug derived from the city name
- Facts join to this table and quality checks assert there are no orphans

</details>

<details>
<summary><b>marts.fct_weather_hourly</b> — fact table</summary>

One row equals one city and one hour of observation.

- Grain `(city_id, observed_at)` is enforced by a primary key
- Adds a derived metric: a simplified wind-chill `feels_like_c`
- Indexed by `observed_date` for range queries

</details>

<details>
<summary><b>marts.agg_weather_daily</b> — analytics mart</summary>

Daily aggregates per city.

- Min, max and average temperature, total precipitation, peak wind
- `day_completeness` shows what share of the 24 hours actually arrived
- This is the table a BI tool would query

</details>

<details>
<summary><b>Data quality</b> — 7 checks</summary>

A separate DAG task. Every check is a SQL query returning one number plus a predicate that decides pass or fail.

- Empty mart, duplicate grain, NULLs and out-of-range values
- Orphan foreign keys between facts and the dimension
- Freshness: the newest observation must be under 48 hours old

</details>

### Airflow DAG

`weather_elt` runs daily at 03:00 UTC and consists of three tasks:

| Task | What it does |
|---|---|
| `extract_and_load` | Pulls hourly weather for 6 cities and writes it into `raw` |
| `build_models` | Rebuilds `staging` and `marts` from SQL scripts |
| `data_quality` | Runs the checks; a failed task means bad data |

### Warehouse layers

| Layer | Object | Purpose |
|---|---|---|
| raw | `raw.weather_hourly` | Data as it came from the API, PK `(city, observed_at)` |
| staging | `staging.stg_weather_hourly` | Typing, deduplication, filtering invalid values |
| marts | `marts.dim_city` | Dimension: city, country, coordinates |
| marts | `marts.fct_weather_hourly` | Facts: city × hour + derived `feels_like_c` |
| marts | `marts.agg_weather_daily` | Daily aggregates + day completeness |

### Key technical decisions

- **Idempotency.** Loading goes through `INSERT ... ON CONFLICT (city, observed_at) DO UPDATE`. Re-running the DAG for the same date creates no duplicates — which matters because Airflow retries tasks.
- **Retries with backoff** on the API client: network hiccups and 5xx responses don't take down the whole run.
- **Early schema validation.** Open-Meteo returns data in columns; if arrays have different lengths or a field is missing, the pipeline fails with a clear error instead of writing garbage into the warehouse.
- **All transformation lives in SQL** (the ELT approach): models sit in `sql/`, are versioned in git, and their order is encoded in the file names.
- **Data quality is its own task**, not a comment in the code: empty mart, duplicate grain, NULLs and outliers, orphan keys and data freshness.

---

## Quick start

```bash
git clone https://github.com/Oxneed223/DataEnPetProj.git
cd DataEnPetProj
make up                      # Postgres + Airflow
```

Airflow UI: <http://localhost:8080> (login / password — `airflow` / `airflow`).
The admin user is created once by the `airflow-init` service on first start. If the login is rejected because you started an older version before, run `make clean` and `make up` again.
Enable the `weather_elt` DAG and hit Trigger.

### Without Airflow

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
docker compose up -d postgres
python scripts/run_pipeline.py --days 3
```

### Inspect the result

```bash
make psql
```

```sql
SELECT city_name, observed_date, avg_temperature_c, max_wind_speed_ms
FROM marts.agg_weather_daily
ORDER BY observed_date DESC, city_name
LIMIT 20;
```

---

## Tests

```bash
make lint    # ruff
make test    # pytest
```

- Unit tests (`test_extract.py`, `test_load.py`, `test_quality.py`) need no database: HTTP is mocked with `responses`.
- Integration tests (`test_integration.py`) spin up a real Postgres and run the whole path load → transform → quality. They run when `RUN_INTEGRATION_TESTS=1`.
- CI (GitHub Actions) on every push and PR: lint plus both kinds of tests against a Postgres service.

---

## Structure

```
├── dags/weather_elt_dag.py       # Airflow DAG (TaskFlow API)
├── src/weather_elt/
│   ├── config.py                 # cities, Postgres connection
│   ├── extract.py                # Open-Meteo client, retries, parsing
│   ├── load.py                   # idempotent writes into raw
│   ├── transform.py              # running the SQL models
│   └── quality.py                # data quality checks
├── sql/                          # DDL and models (ddl_*, transform_*)
├── tests/                        # unit + integration
├── scripts/run_pipeline.py       # run without Airflow
├── docs/                         # architecture diagram + interactive page
├── docker-compose.yml            # Postgres + Airflow
└── .github/workflows/ci.yml      # lint and tests
```

## Configuration

Environment variables (see `.env.example`): `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`.
The list of cities lives in `src/weather_elt/config.py`.

Data source: [Open-Meteo](https://open-meteo.com/) — a free API with no key required, CC BY 4.0.

## License

MIT
