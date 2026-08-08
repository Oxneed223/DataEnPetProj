# weather-elt-pipeline

[English](README.md) · [Українська](README.uk.md) · **Русский**

ELT-пайплайн погодных данных: **Open-Meteo API → PostgreSQL → витрины**, оркестрация в **Apache Airflow**, проверки качества данных и CI.

Проект показывает базовый рабочий цикл Data Engineer: инкрементальная и **идемпотентная** загрузка, слоистая модель хранилища (raw → staging → marts), тесты и автоматический прогон в CI.

![CI](https://github.com/Oxneed223/DataEnPetProj/actions/workflows/ci.yml/badge.svg)

---

## Архитектура

<p align="center">
  <img src="docs/architecture.svg" alt="Поток данных: Open-Meteo API → raw → staging → marts → проверки качества" width="100%">
</p>

<p align="center">
  <a href="https://oxneed223.github.io/DataEnPetProj/"><b>→ Открыть интерактивную схему</b></a> — нажмите на любой блок, чтобы посмотреть, что он делает
</p>

<details>
<summary><b>Open-Meteo API</b> — источник</summary>

Бесплатный публичный API погоды, ключ не нужен. Пайплайн забирает почасовую температуру, влажность, скорость ветра и осадки по шести европейским городам.

- 6 городов × 24 часа ≈ 144 строки в сутки
- Запросы идут с ретраями и экспоненциальным бэкоффом
- Ответ приходит колонками и разворачивается в строки

</details>

<details>
<summary><b>extract.py</b> — HTTP-клиент и парсер</summary>

Проверяет структуру ответа до того, как данные дойдут до базы.

- Падает с внятной ошибкой, если поля нет или массивы разной длины
- Каждая метка времени явно помечается как UTC
- Возвращает плоские словари, готовые к вставке

</details>

<details>
<summary><b>raw.weather_hourly</b> — зона приземления</summary>

Данные лежат ровно такими, какими пришли, плюс метаданные загрузки.

- Первичный ключ `(city, observed_at)` повторяет гранулярность источника
- `ON CONFLICT DO UPDATE` делает перезагрузку идемпотентной
- Трансформации никогда не пишут обратно в этот слой

</details>

<details>
<summary><b>staging.stg_weather_hourly</b> — слой очистки</summary>

Типизация, дедупликация и отсев физически невозможных значений.

- Дубли разрешаются выбором самого свежего `ingested_at`
- Строки с температурой вне −70…60 °C отбрасываются
- Добавляет `observed_date` и `observed_hour` в явном UTC

</details>

<details>
<summary><b>marts.dim_city</b> — измерение городов</summary>

Одна строка на город с координатами.

- `DISTINCT ON` оставляет самые актуальные атрибуты каждого города
- `city_id` — устойчивый слаг, собранный из названия города
- Факты джойнятся сюда, а проверки ищут «сирот»

</details>

<details>
<summary><b>marts.fct_weather_hourly</b> — таблица фактов</summary>

Одна строка — один город и один час наблюдения.

- Гранулярность `(city_id, observed_at)` закреплена первичным ключом
- Добавляет производную метрику: упрощённый wind chill `feels_like_c`
- Индекс по `observed_date` для запросов по диапазону дат

</details>

<details>
<summary><b>marts.agg_weather_daily</b> — витрина для аналитики</summary>

Дневные агрегаты по городам.

- Минимум, максимум и средняя температура, сумма осадков, пик ветра
- `day_completeness` показывает, какая доля из 24 часов реально дошла
- Именно в эту таблицу ходил бы BI-инструмент

</details>

<details>
<summary><b>Качество данных</b> — 7 проверок</summary>

Отдельный таск DAG. Каждая проверка — SQL-запрос, возвращающий одно число, плюс предикат, который решает: прошло или нет.

- Пустая витрина, дубли гранулярности, NULL и значения вне диапазона
- Осиротевшие ключи между фактами и измерением
- Свежесть: самое новое наблюдение не старше 48 часов

</details>

### Airflow DAG

`weather_elt` запускается ежедневно в 03:00 UTC и состоит из трёх тасков:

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

Airflow UI: <http://localhost:8080> (логин / пароль — `airflow` / `airflow`).
Пользователя создаёт сервис `airflow-init` один раз, при первом запуске. Если логин не принимается, потому что раньше поднималась старая версия, сделайте `make clean` и `make up` заново.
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
├── docs/                         # схема архитектуры + интерактивная страница
├── docker-compose.yml            # Postgres + Airflow
└── .github/workflows/ci.yml      # линт и тесты
```

## Конфигурация

Переменные окружения (см. `.env.example`): `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`.
Список городов — в `src/weather_elt/config.py`.

Источник данных: [Open-Meteo](https://open-meteo.com/) — бесплатный API без ключа, CC BY 4.0.

## Лицензия

MIT
