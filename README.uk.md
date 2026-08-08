# weather-elt-pipeline

[English](README.md) · **Українська** · [Русский](README.ru.md)

ELT-пайплайн погодних даних: **Open-Meteo API → PostgreSQL → вітрини**, оркестрація в **Apache Airflow**, перевірки якості даних і CI.

Проєкт показує щоденний робочий цикл Data Engineer: інкрементальне та **ідемпотентне** завантаження, шарувата модель сховища (raw → staging → marts), тести й автоматичний прогін у CI.

![CI](https://github.com/Oxneed223/DataEnPetProj/actions/workflows/ci.yml/badge.svg)

---

## Архітектура

<p align="center">
  <img src="docs/architecture.svg" alt="Потік даних: Open-Meteo API → raw → staging → marts → перевірки якості" width="100%">
</p>

<p align="center">
  <a href="https://oxneed223.github.io/DataEnPetProj/"><b>→ Відкрити інтерактивну схему</b></a> — натисніть будь-який блок, щоб побачити, що він робить
</p>

<details>
<summary><b>Open-Meteo API</b> — джерело</summary>

Безкоштовний публічний API погоди, ключ не потрібен. Пайплайн забирає погодинну температуру, вологість, швидкість вітру та опади для шести європейських міст.

- 6 міст × 24 години ≈ 144 рядки на добу
- Запити виконуються з ретраями та експоненційним бекофом
- Відповідь приходить колонками й розвертається у рядки

</details>

<details>
<summary><b>extract.py</b> — HTTP-клієнт і парсер</summary>

Перевіряє структуру відповіді ще до того, як дані дійдуть до бази.

- Падає з явною помилкою, якщо немає поля або масиви різної довжини
- Кожна мітка часу явно позначається як UTC
- Повертає плоскі словники, готові до вставки

</details>

<details>
<summary><b>raw.weather_hourly</b> — зона приземлення</summary>

Дані зберігаються рівно такими, якими прийшли, плюс метадані завантаження.

- Первинний ключ `(city, observed_at)` повторює гранулярність джерела
- `ON CONFLICT DO UPDATE` робить перезавантаження ідемпотентним
- Трансформації ніколи не пишуть назад у цей шар

</details>

<details>
<summary><b>staging.stg_weather_hourly</b> — шар очищення</summary>

Типізація, дедуплікація та відсів фізично неможливих значень.

- Дублі розв’язуються вибором найсвіжішого `ingested_at`
- Рядки з температурою поза −70…60 °C відкидаються
- Додає `observed_date` та `observed_hour` у явному UTC

</details>

<details>
<summary><b>marts.dim_city</b> — вимір міст</summary>

Один рядок на місто з координатами.

- `DISTINCT ON` лишає найактуальніші атрибути кожного міста
- `city_id` — стабільний слаг, утворений з назви міста
- Факти джойняться сюди, а перевірки шукають «сиріт»

</details>

<details>
<summary><b>marts.fct_weather_hourly</b> — таблиця фактів</summary>

Один рядок — одне місто й одна година спостереження.

- Гранулярність `(city_id, observed_at)` закріплена первинним ключем
- Додає похідну метрику: спрощений wind chill `feels_like_c`
- Індекс за `observed_date` для запитів по діапазону дат

</details>

<details>
<summary><b>marts.agg_weather_daily</b> — вітрина для аналітики</summary>

Денні агрегати по містах.

- Мінімум, максимум і середня температура, сума опадів, пік вітру
- `day_completeness` показує, яка частка з 24 годин реально дійшла
- Саме до цієї таблиці ходив би BI-інструмент

</details>

<details>
<summary><b>Якість даних</b> — 7 перевірок</summary>

Окремий таск DAG. Кожна перевірка — SQL-запит, що повертає одне число, плюс предикат, який вирішує: пройшло чи ні.

- Порожня вітрина, дублі гранулярності, NULL і значення поза діапазоном
- Осиротілі ключі між фактами та виміром
- Свіжість: найновіше спостереження має бути молодшим за 48 годин

</details>

### Airflow DAG

`weather_elt` запускається щодня о 03:00 UTC і складається з трьох тасків:

| Таск | Що робить |
|---|---|
| `extract_and_load` | Тягне погодинну погоду по 6 містах, пише в `raw` |
| `build_models` | Перезбирає `staging` і `marts` SQL-скриптами |
| `data_quality` | Ганяє перевірки; падіння таска = погані дані |

### Шари сховища

| Шар | Обʼєкт | Призначення |
|---|---|---|
| raw | `raw.weather_hourly` | Дані як прийшли з API, PK `(city, observed_at)` |
| staging | `staging.stg_weather_hourly` | Типізація, дедуплікація, відсів невалідних значень |
| marts | `marts.dim_city` | Вимір: місто, країна, координати |
| marts | `marts.fct_weather_hourly` | Факти: місто × година + похідна `feels_like_c` |
| marts | `marts.agg_weather_daily` | Денні агрегати + повнота доби |

### Ключові технічні рішення

- **Ідемпотентність.** Завантаження через `INSERT ... ON CONFLICT (city, observed_at) DO UPDATE`. Перезапуск DAG за ту саму дату не створює дублів — важливо, бо Airflow ретраїть таски.
- **Ретраї з бекофом** на боці API-клієнта: мережеві збої та 5xx не роняють увесь запуск.
- **Рання валідація схеми.** Open-Meteo віддає дані колонками; якщо масиви різної довжини або поля немає — падаємо зі зрозумілою помилкою, а не пишемо сміття у сховище.
- **Уся трансформація в SQL** (підхід ELT): моделі лежать у `sql/`, версіонуються в git, порядок заданий номерами в іменах файлів.
- **Якість даних як окремий таск**, а не як коментар у коді: порожня вітрина, дублі гранулярності, NULL і викиди, осиротілі ключі та свіжість даних.

---

## Швидкий старт

```bash
git clone https://github.com/Oxneed223/DataEnPetProj.git
cd DataEnPetProj
make up                      # Postgres + Airflow
```

Airflow UI: <http://localhost:8080> (логін / пароль — `airflow` / `airflow`).
Користувача створює сервіс `airflow-init` один раз, під час першого запуску. Якщо логін не приймається, бо раніше піднімалася стара версія, зробіть `make clean` і `make up` знову.
Увімкніть DAG `weather_elt` і натисніть Trigger.

### Без Airflow

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
docker compose up -d postgres
python scripts/run_pipeline.py --days 3
```

### Подивитися результат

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

## Тести

```bash
make lint    # ruff
make test    # pytest
```

- Юніт-тести (`test_extract.py`, `test_load.py`, `test_quality.py`) не потребують БД: HTTP замокано через `responses`.
- Інтеграційні (`test_integration.py`) піднімають справжній Postgres і проганяють увесь шлях load → transform → quality. Запускаються при `RUN_INTEGRATION_TESTS=1`.
- CI (GitHub Actions) на кожен push і PR: лінт та обидва види тестів із сервісом Postgres.

---

## Структура

```
├── dags/weather_elt_dag.py       # Airflow DAG (TaskFlow API)
├── src/weather_elt/
│   ├── config.py                 # міста, підключення до Postgres
│   ├── extract.py                # клієнт Open-Meteo, ретраї, парсинг
│   ├── load.py                   # ідемпотентний запис у raw
│   ├── transform.py              # прогін SQL-моделей
│   └── quality.py                # перевірки якості даних
├── sql/                          # DDL і моделі (ddl_*, transform_*)
├── tests/                        # unit + integration
├── scripts/run_pipeline.py       # запуск без Airflow
├── docs/                         # схема архітектури + інтерактивна сторінка
├── docker-compose.yml            # Postgres + Airflow
└── .github/workflows/ci.yml      # лінт і тести
```

## Конфігурація

Змінні оточення (див. `.env.example`): `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`.
Список міст — у `src/weather_elt/config.py`.

Джерело даних: [Open-Meteo](https://open-meteo.com/) — безкоштовний API без ключа, CC BY 4.0.

## Ліцензія

MIT
