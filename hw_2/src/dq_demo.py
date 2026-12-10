import json
from pathlib import Path

from src.pipeline import HOOK, transform_stg


def seed_invalid_fixture():
    payload = json.loads((Path('/opt/airflow/sample_data') / 'berlin_batch_2026_01.json').read_text())
    payload['results'][0]['latitude'] = 999
    HOOK.run("""
      INSERT INTO raw.geocoding_batches(batch_id, source_query, payload)
      VALUES ('dq_bad_fixture', 'intentional invalid latitude', %s::jsonb)
      ON CONFLICT(batch_id) DO UPDATE SET payload=EXCLUDED.payload
    """, parameters=(json.dumps(payload),))


def reject_invalid_fixture():
    # This task is expected to fail with ValueError; that is the data-quality assertion.
    return transform_stg('dq_bad_fixture')
