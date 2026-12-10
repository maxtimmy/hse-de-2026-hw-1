import json
from pathlib import Path

from airflow.providers.postgres.hooks.postgres import PostgresHook

DATA = Path('/opt/airflow/sample_data')
HOOK = PostgresHook(postgres_conn_id='warehouse')
FIELDS = ('id', 'name', 'country', 'country_code', 'admin1', 'latitude', 'longitude', 'elevation', 'population', 'timezone', 'feature_code')


def load_raw(batch_id: str, filename: str, source_query: str = 'name=Berlin&count=100'):
    payload = json.loads((DATA / filename).read_text())
    if not isinstance(payload.get('results'), list):
        raise ValueError('API payload must contain results list')
    HOOK.run("""
      INSERT INTO raw.geocoding_batches(batch_id, source_query, payload)
      VALUES (%s,%s,%s::jsonb) ON CONFLICT(batch_id) DO UPDATE SET
        source_query=EXCLUDED.source_query, payload=EXCLUDED.payload
    """, parameters=(batch_id, source_query, json.dumps(payload)))
    return batch_id


def transform_stg(batch_id: str):
    conn = HOOK.get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute('SELECT payload FROM raw.geocoding_batches WHERE batch_id=%s', (batch_id,))
                row = cur.fetchone()
                if not row:
                    raise ValueError(f'Unknown batch {batch_id}')
                payload = row[0]
                cur.execute('DELETE FROM stg.geocoding_locations WHERE batch_id=%s', (batch_id,))
                values = []
                for item in payload['results']:
                    if item.get('id') is None or not item.get('name') or item.get('latitude') is None or item.get('longitude') is None:
                        raise ValueError(f'Missing required source fields: {item}')
                    values.append((batch_id, item['id'], item['name'], item.get('country'), item.get('country_code'), item.get('admin1'), item['latitude'], item['longitude'], item.get('elevation'), item.get('population'), item.get('timezone'), item.get('feature_code')))
                if values:
                    from psycopg2.extras import execute_values
                    execute_values(cur, '''INSERT INTO stg.geocoding_locations(batch_id,location_id,name,country,country_code,admin1,latitude,longitude,elevation_m,population,timezone,feature_code) VALUES %s''', values)
                cur.execute('''SELECT count(*), count(DISTINCT location_id), count(*) FILTER (WHERE name IS NULL OR btrim(name)=''), count(*) FILTER (WHERE latitude NOT BETWEEN -90 AND 90 OR longitude NOT BETWEEN -180 AND 180), count(*) FILTER (WHERE population < 0) FROM stg.geocoding_locations WHERE batch_id=%s''', (batch_id,))
                total, unique_ids, bad_names, bad_coords, bad_pop = cur.fetchone()
                if total != unique_ids or bad_names or bad_coords or bad_pop:
                    raise ValueError(f'DQ failed: rows={total}, unique={unique_ids}, names={bad_names}, coords={bad_coords}, population={bad_pop}')
                return {'rows': total, 'unique_ids': unique_ids}
    finally:
        conn.close()


def merge_ods(batch_id: str):
    conn = HOOK.get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                # SCD2 uses ingestion/observation time because the source has no change timestamp.
                cur.execute('''UPDATE ods.geocoding_locations_history h
                SET valid_to=now(), is_current=FALSE
                FROM stg.geocoding_locations s
                WHERE s.batch_id=%s AND h.location_id=s.location_id AND h.is_current AND h.source_batch_id <= s.batch_id
                  AND (h.name,h.country,h.country_code,h.admin1,h.latitude,h.longitude,h.elevation_m,h.population,h.timezone,h.feature_code)
                      IS DISTINCT FROM (s.name,s.country,s.country_code,s.admin1,s.latitude,s.longitude,s.elevation_m,s.population,s.timezone,s.feature_code)''', (batch_id,))
                cur.execute('''INSERT INTO ods.geocoding_locations_history(location_id,name,country,country_code,admin1,latitude,longitude,elevation_m,population,timezone,feature_code,source_batch_id,valid_from,is_current)
                SELECT s.location_id,s.name,s.country,s.country_code,s.admin1,s.latitude,s.longitude,s.elevation_m,s.population,s.timezone,s.feature_code,s.batch_id,now(),TRUE
                FROM stg.geocoding_locations s WHERE s.batch_id=%s
                  AND NOT EXISTS (SELECT 1 FROM ods.geocoding_locations_history h WHERE h.location_id=s.location_id AND h.is_current
                    AND (h.source_batch_id > s.batch_id OR (h.name,h.country,h.country_code,h.admin1,h.latitude,h.longitude,h.elevation_m,h.population,h.timezone,h.feature_code)
                        IS NOT DISTINCT FROM (s.name,s.country,s.country_code,s.admin1,s.latitude,s.longitude,s.elevation_m,s.population,s.timezone,s.feature_code)))''', (batch_id,))
                cur.execute('''INSERT INTO ods.geocoding_locations(location_id,name,country,country_code,admin1,latitude,longitude,elevation_m,population,timezone,feature_code,source_query,source_batch_id)
                SELECT s.location_id,s.name,s.country,s.country_code,s.admin1,s.latitude,s.longitude,s.elevation_m,s.population,s.timezone,s.feature_code,r.source_query,s.batch_id
                FROM stg.geocoding_locations s JOIN raw.geocoding_batches r USING(batch_id) WHERE s.batch_id=%s
                ON CONFLICT(location_id) DO UPDATE SET name=EXCLUDED.name,country=EXCLUDED.country,country_code=EXCLUDED.country_code,admin1=EXCLUDED.admin1,latitude=EXCLUDED.latitude,longitude=EXCLUDED.longitude,elevation_m=EXCLUDED.elevation_m,population=EXCLUDED.population,timezone=EXCLUDED.timezone,feature_code=EXCLUDED.feature_code,source_query=EXCLUDED.source_query,source_batch_id=EXCLUDED.source_batch_id,loaded_at=now()
                WHERE (ods.geocoding_locations.name,ods.geocoding_locations.country,ods.geocoding_locations.country_code,ods.geocoding_locations.admin1,ods.geocoding_locations.latitude,ods.geocoding_locations.longitude,ods.geocoding_locations.elevation_m,ods.geocoding_locations.population,ods.geocoding_locations.timezone,ods.geocoding_locations.feature_code) IS DISTINCT FROM (EXCLUDED.name,EXCLUDED.country,EXCLUDED.country_code,EXCLUDED.admin1,EXCLUDED.latitude,EXCLUDED.longitude,EXCLUDED.elevation_m,EXCLUDED.population,EXCLUDED.timezone,EXCLUDED.feature_code)''', (batch_id,))
                cur.execute('''INSERT INTO ods.etl_state(pipeline_name,last_batch_id) VALUES('geocoding',%s) ON CONFLICT(pipeline_name) DO UPDATE SET last_batch_id=EXCLUDED.last_batch_id,updated_at=now()''', (batch_id,))
                cur.execute('SELECT count(*), count(DISTINCT location_id) FROM ods.geocoding_locations')
                return cur.fetchone()
    finally:
        conn.close()
