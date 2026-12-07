# ДЗ-1 — ETL из REST API в PostgreSQL

Одноразовый ETL загружает результаты поиска населённых пунктов из **[Open-Meteo Geocoding API](https://open-meteo.com/en/docs/geocoding-api)** в PostgreSQL: `https://geocoding-api.open-meteo.com/v1/search`. API не требует ключа. Запрос `name=Berlin&count=100&language=en&format=json` возвращает до 100 совпадений; число записей в каждом поиске меняется вместе с данными сервиса. При контрольном запросе получено 100 результатов.

Выбранный источник — REST API, как требуется для верхней оценки задания. Геокодер возвращает координаты, страну, административный регион, население и другие характеристики, поэтому можно показать нормализацию вложенного JSON в табличную схему. Запрос в ноутбуке конфигурируется именем города.

## Схема источника

Ответ имеет верхнеуровневые поля `results` (массив объектов) и `generationtime_ms` (число). Пример объекта:

```json
{"id":2950159,"name":"Berlin","latitude":52.52437,"longitude":13.41053,"elevation":74.0,"feature_code":"PPLC","country_code":"DE","timezone":"Europe/Berlin","population":3426354,"country":"Germany","admin1":"State of Berlin"}
```

Сохраняются: `id` (integer), `name` (string), `country` (string), `country_code` (string), `admin1` (string), `latitude`/`longitude` (number), `elevation` (number), `population` (integer), `timezone` (string), `feature_code` (string). Необязательные значения остаются `NULL`.

## Целевая таблица

`analytics.geocoding_locations`: `location_id BIGINT PRIMARY KEY`, `name TEXT NOT NULL`, `country TEXT`, `country_code CHAR(2)`, `admin1 TEXT`, `latitude DOUBLE PRECISION NOT NULL`, `longitude DOUBLE PRECISION NOT NULL`, `elevation_m DOUBLE PRECISION`, `population BIGINT`, `timezone TEXT`, `feature_code TEXT`, `source_query TEXT NOT NULL`, `loaded_at TIMESTAMPTZ`. CHECK ограничивает координаты допустимым диапазоном. Первичный ключ API `id` обеспечивает идемпотентную загрузку.

## Архитектура

```mermaid
flowchart LR
  A[Open-Meteo Geocoding REST API] -->|GET JSON| B[pandas: типы и очистка]
  B -->|INSERT ON CONFLICT DO NOTHING| C[(PostgreSQL 16.4\nanalytics.geocoding_locations)]
```

## Запуск

```bash
git clone https://github.com/maxtimmy/hse-de-2026-hw-1.git
cd hse-de-2026-hw-1
cp .env.example .env
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait
jupyter notebook notebooks/etl.ipynb
```

Запустите все ячейки сверху вниз. Ноутбук по умолчанию ищет `Berlin`, до 100 совпадений. Чтобы повторный запуск искал другой населённый пункт, измените `SEARCH_NAME` в конфигурационной ячейке. Затем проверьте результат:

```bash
docker compose exec -T postgres psql -U etl -d etl -c 'SELECT COUNT(*) FROM analytics.geocoding_locations;'
docker compose exec -T postgres psql -U etl -d etl -c 'SELECT name, country, latitude, longitude, population FROM analytics.geocoding_locations ORDER BY name LIMIT 5;'
```

Ключи API не нужны. Пароль PostgreSQL задаётся только в локальном `.env`, который исключён из Git. Образы закреплены версиями, база доступна только на localhost, данные сохраняются в Docker volume `postgres_data`.

## Результат выполнения

Ноутбук проверен запуском сверху вниз с логированием этапов и ошибок: извлечено 100 объектов, подготовлено 100 строк, загружено 100 строк; повторный запуск оставил в таблице те же 100 строк. Вывод последней ячейки:

```text
Всего строк в целевой таблице: 100
   location_id    name        country  latitude  longitude  population
0      5083330  Berlin  United States  44.46867  -71.18508        9367
1      4500771  Berlin  United States  39.79123  -74.92905        7590
2      5245497  Berlin  United States  43.96804  -88.94345        5420
3      4348460  Berlin  United States  38.32262  -75.21769        5065
4      2950159  Berlin        Germany  52.52437   13.41053     3426354
```

## Что можно улучшить

Добавить расписание загрузки, хранить время обновления API-объекта отдельно от времени загрузки и реализовать backoff на HTTP 429/5xx. Текущая задача — разовая загрузка одного поискового запроса, как требует ДЗ-1.
