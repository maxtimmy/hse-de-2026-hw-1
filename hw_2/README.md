# ДЗ2 — Airflow пайплайн геокодера Open-Meteo

Продолжение [ДЗ1](https://github.com/maxtimmy/hse-de-2026-hw-1): сохранены Open-Meteo Geocoding API и бизнес-ключ `id`; ноутбучный ETL перенесён в декомпозированный Airflow DAG. Ответы API приложены в виде фиксированных JSON, поэтому запуск воспроизводится без сети.

## Слои и поток

```mermaid
flowchart LR
  A[Фиксированные JSON-пакеты] -->|batch_id, полный payload| B[(raw.geocoding_batches)]
  B -->|типизация, валидация| C[(stg.geocoding_locations)]
  C -->|upsert по location_id| D[(ods.geocoding_locations)]
  D --> E[(ods.etl_state)]
  C -->|изменения атрибутов| F[(ods.geocoding_locations_history)]
```

| Таблица | Назначение, гранулярность и ключ | Поля и типы | Обновление |
|---|---|---|---|
| `raw.geocoding_batches` | Исходный API snapshot; одна строка на `batch_id` (PK) | `batch_id TEXT`, `source_query TEXT`, `payload JSONB`, `loaded_at TIMESTAMPTZ` | Тот же batch заменяет payload идемпотентно |
| `stg.geocoding_locations` | Типизированные результаты; строка на пару пакет/объект, PK `(batch_id, location_id)` | `location_id BIGINT`, `name/country/admin1/timezone/feature_code TEXT`, `country_code CHAR(2)`, `latitude/longitude/elevation_m DOUBLE PRECISION`, `population BIGINT` | Каждый пакет пересобирается при повторе |
| `ods.geocoding_locations` | Текущее состояние географического объекта; строка на `location_id` (PK) | Поля STG, `source_query TEXT`, `source_batch_id TEXT`, `loaded_at TIMESTAMPTZ` | Upsert по `location_id`, только изменившиеся атрибуты обновляются |
| `ods.etl_state` | Последний применённый пакет; строка на `pipeline_name` (PK) | `last_batch_id TEXT`, `updated_at TIMESTAMPTZ` | Записывается после каждого merge |
| `ods.geocoding_locations_history` | История SCD2; строки на версию `location_id`, surrogate PK `history_id`, частичный уникальный индекс на одну актуальную версию | Атрибуты сущности, `source_batch_id TEXT`, `valid_from/valid_to TIMESTAMPTZ`, `is_current BOOLEAN` | Изменение закрывает текущую версию и добавляет новую; повтор пакета не добавляет версий |

DAG `geocoding_incremental` выполняет `load_raw → transform_stg → merge_ods` для пакета `berlin_2026_01`, затем такую же цепочку для `berlin_2026_02`. Порядок пакетов закреплён зависимостью в DAG. STG проверяет уникальность ключа (ограничение PK и контроль distinct), обязательное имя, диапазоны координат и неотрицательное население. Ошибка проверки выбрасывает исключение и переводит задачу в `failed`.

### Стратегия загрузки

Инкремент реализован в ODS: два последовательных snapshot сопоставляются по `id`, новые строки вставляются, изменённые перезаписываются. Прогресс хранится в `ods.etl_state`; RAW сохраняет вход каждого пакета. Для воспроизводимой демонстрации второй JSON является фиксированным тестовым пакетом на основе первого: у объекта `2950159` изменены `population` и `admin1`. Суффиксы `2026_01` и `2026_02` — идентификаторы учебных пакетов, а не утверждение о датах фактических ответов API. Повтор того же `batch_id` заменяет его RAW snapshot, пересобирает строки STG и не создаёт дубликатов в ODS.

Источник не append-only: API может менять атрибуты и состав выдачи. Обновлённые/поздно замеченные объекты применяются при следующем snapshot. Отсутствие объекта в выдаче не считается удалением, так как оно может быть связано с поисковым запросом или лимитом; удаление требует отдельного подтверждения источника. SCD2 хранит историю атрибутов и полуоткрытые интервалы `[valid_from, valid_to)`. Так как у API нет времени изменения объекта, границы задаёт время обработки snapshot (`now()` PostgreSQL). Пакеты сортируются согласованными `batch_id` и зависимостью DAG; опоздавшие данные должны приходить новым, более поздним batch id. Удаления в историю не записываются без подтверждения источника.

## Запуск

Нужен Docker Compose v2. Из каталога `hw_2`:

```bash
cp .env.example .env
docker compose -p hw_2 up -d --wait
```

Откройте [http://localhost:8080](http://localhost:8080), логин `airflow`, пароль из `AIRFLOW_PASSWORD` (по умолчанию `airflow`), и запустите DAG `geocoding_incremental`. Основной результат хранится в PostgreSQL `postgres`, Airflow metadata — в отдельном PostgreSQL `airflow-db`. Подключение `warehouse` автоматически задаётся переменной `AIRFLOW_CONN_WAREHOUSE`. Все пароли задаются в локальном `.env`, исключённом из Git; перед публикацией замените демонстрационные значения.

Для повторной проверки нажмите Trigger DAG ещё раз. В DAG есть отдельный демонстрационный негативный поток `geocoding_quality_negative`: он внедряет широту `999` в пакет `dq_bad_fixture`, после чего validation task ожидаемо становится `failed`. Плохой fixture остаётся в RAW для аудита и не попадает в ODS.

Чтение слоёв:

```bash
docker compose -p hw_2 exec -T postgres psql -U etl -d etl -c "SELECT batch_id, jsonb_array_length(payload->'results') FROM raw.geocoding_batches ORDER BY batch_id;"
docker compose -p hw_2 exec -T postgres psql -U etl -d etl -c 'SELECT batch_id,count(*),count(DISTINCT location_id) FROM stg.geocoding_locations GROUP BY batch_id ORDER BY batch_id;'
docker compose -p hw_2 exec -T postgres psql -U etl -d etl -c 'SELECT count(*),count(DISTINCT location_id) FROM ods.geocoding_locations;'
docker compose -p hw_2 exec -T postgres psql -U etl -d etl -c 'SELECT location_id,name,population,source_batch_id FROM ods.geocoding_locations ORDER BY location_id LIMIT 10;'
docker compose -p hw_2 exec -T postgres psql -U etl -d etl -c 'SELECT location_id,population,source_batch_id,valid_from,valid_to,is_current FROM ods.geocoding_locations_history WHERE location_id=2950159 ORDER BY valid_from;'
docker compose -p hw_2 exec -T postgres psql -U etl -d etl -c 'SELECT pipeline_name,last_batch_id,updated_at FROM ods.etl_state;'
```

Остановка без удаления данных: `docker compose -p hw_2 down`. Команда `docker compose -p hw_2 down -v` удалит локальные базы и применяется только для полного сброса учебного окружения.

## Подтверждение запуска и повтора

Успешные реальные DAG runs выполнены 10.12.2026 в `00:26:03 UTC` и `00:26:36 UTC` на одинаковых фиксированных пакетах. Во всех шести задачах каждого запуска статус `success`. После повтора: STG — по 100 строк и 100 уникальных ключей в каждом пакете; ODS — 100 строк и 100 уникальных ключей. История содержит 101 версию для 100 сущностей; объект `2950159` имеет две версии: исходную и изменённую, ровно одна из них актуальна. Повтор не увеличил число версий. Текущие ODS атрибуты: population `3426355`, изменённый `admin1`, `source_batch_id=berlin_2026_02`.

Негативный запуск `geocoding_quality_negative` завершился `failed` на `validate_and_fail_on_invalid_latitude`: `coords=1` для строки с широтой 999.

Подтверждения сохранены в `evidence/airflow_runs.txt`, `evidence/warehouse_checks.txt`, `evidence/replay_comparison.md`, `evidence/quality_success.txt`, `evidence/quality_failure.txt` и `evidence/quality_failure_task.log`.
