# weather-elt-pipeline

ELT-пайплайн погодных данных: **Open-Meteo API → PostgreSQL → витрины**, оркестрация в **Apache Airflow**, проверки качества данных и CI.

Проект показывает базовый рабочий цикл Data Engineer: инкрементальная и **идемпотентная** загрузка, слоистая модель хранилища (raw → staging → marts), тесты и автоматический прогон в CI.

![CI](https://github.com/Oxneed223/DataEnPetProj/actions/workflows/ci.yml/badge.svg)

---

## Архитектура

```mermaid
flowchart LR
    A[Open-Meteo API] -->|extract| B[extract.py]
    B -->|load, ON CONFLICT| C[(raw.weather_hourly)]
    C -->|SQL| D[(staging.stg_weather_hourly)]
    D --> E[(marts.dim_city)]
    D --> F[(marts.fct_weather_hourly)]
    F --> G[(marts.agg_weather_daily)]
    G --> H{Data Quality<br/>7 проверок}
```

Airflow DAG `weather_elt` (ежедневно в 03:00 UTC) состоит из трёх тасков:

| Таск | Что делает |
|---|---|
| `extract_and_load` | Тянет почасовую погоду по 6 городам, пишет в `raw` |
| `build_models` | Пересобирает `staging` и `marts` SQL-скриптами |
| `data_quality` | Гоняет проверки; падение таска = плохие данные |

### Слои хранилища

| Слой | Объект | Назначение |
|---|---|---|
| raw | `raw.weather_hourly` | Данные как пришли из API, PK `(city, observed_at)` |
| staging | `staging.stg_weather_hourly` | Типизация, дедупликация, отсев невалидных значений |
| marts | `marts.dim_city` | Измерение: город, страна, координаты |
| marts | `marts.fct_weather_hourly` | Факты: город × час + производная `feels_like_c` |
| marts | `marts.agg_weather_daily` | Дневные агрегаты + полнота суток |

### Ключевые технические решения

- **Идемпотентность.** Загрузка через `INSERT ... ON CONFLICT (city, observed_at) DO UPDATE`. Перезапуск DAG за ту же дату не создаёт дублей — важно, потому что Airflow ретраит таски.
- **Ретраи с бэкоффом** на стороне API-клиента: сетевые сбои и 5xx не роняют весь запуск.
- **Ранняя валидация схемы.** Open-Meteo отдаёт данные колонками; если массивы разной длины или поля нет — падаем с понятной ошибкой, а не пишем мусор в хранилище.
- **Вся трансформация в SQL** (подход ELT): модели лежат в `sql/`, версионируются в git, порядок задан номерами в имени файла.
- **Data quality как отдельный таск**, а не как комментарий в коде: пустая витрина, дубли по гранулярности, NULL/выбросы, orphan-ключи и свежесть данных.

---

## Быстрый старт

```bash
git clone https://github.com/Oxneed223/DataEnPetProj.git
cd DataEnPetProj
make up                      # Postgres + Airflow
```

Airflow UI: <http://localhost:8080> (логин/пароль — `airflow` / `airflow`).
Включите DAG `weather_elt` и нажмите Trigger.

### Без Airflow

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
docker compose up -d postgres
python scripts/run_pipeline.py --days 3
```

### Посмотреть результат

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

## Тесты

```bash
make lint    # ruff
make test    # pytest
```

- Юнит-тесты (`test_extract.py`, `test_load.py`, `test_quality.py`) не требуют БД: HTTP замокан через `responses`.
- Интеграционные (`test_integration.py`) поднимают реальный Postgres и прогоняют весь путь load → transform → quality. Запускаются при `RUN_INTEGRATION_TESTS=1`.
- CI (GitHub Actions) на каждый push и PR: линт + оба вида тестов с сервисом Postgres.

---

## Структура

```
├── dags/weather_elt_dag.py       # Airflow DAG (TaskFlow API)
├── src/weather_elt/
│   ├── config.py                 # города, подключение к Postgres
│   ├── extract.py                # клиент Open-Meteo, ретраи, парсинг
│   ├── load.py                   # идемпотентная запись в raw
│   ├── transform.py              # прогон SQL-моделей
│   └── quality.py                # проверки качества данных
├── sql/                          # DDL и модели (ddl_*, transform_*)
├── tests/                        # unit + integration
├── scripts/run_pipeline.py       # запуск без Airflow
├── docker-compose.yml            # Postgres + Airflow
└── .github/workflows/ci.yml      # линт и тесты
```

## Конфигурация

Переменные окружения (см. `.env.example`): `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`.
Список городов — в `src/weather_elt/config.py`.

Источник данных: [Open-Meteo](https://open-meteo.com/) — бесплатный API без ключа, CC BY 4.0.

## Что можно добавить дальше

- Партиционирование `raw.weather_hourly` по месяцам и инкрементальные модели вместо full refresh
- Great Expectations или dbt tests вместо самописных проверок
- Экспорт витрин в Parquet / S3 и слой BI (Metabase)

## Лицензия

MIT
