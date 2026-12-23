"""Read the sensor API, check the data, then UPSERT it into PostgreSQL."""
import json
import os
from urllib.request import urlopen

import psycopg2

from pipeline.load import DATABASE_URL

SENSOR_API_URL = os.getenv("SENSOR_API_URL", "http://127.0.0.1:8001/measurements")
FIELDS = ("machine_id", "timestamp", "temperature", "vibration", "rotational_speed")


def ingest_api():
    # URLError and timeouts are OSError: turn them into an error the engine retries
    try:
        with urlopen(SENSOR_API_URL, timeout=5) as response:
            records = json.load(response)
    except OSError as error:
        raise ConnectionError(f"sensor API unreachable: {error}") from error

    # data contract: every field must be present
    valid = [r for r in records if all(r.get(f) is not None for f in FIELDS)]

    connection = psycopg2.connect(DATABASE_URL, connect_timeout=10)
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute("CREATE SCHEMA IF NOT EXISTS industrial")
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS industrial.api_measurements (
                    machine_id text, ts timestamptz, temperature double precision,
                    vibration double precision, rotational_speed integer,
                    PRIMARY KEY (machine_id, ts))""")
            for record in valid:
                cursor.execute("""
                    INSERT INTO industrial.api_measurements VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (machine_id, ts) DO UPDATE SET
                        temperature = EXCLUDED.temperature,
                        vibration = EXCLUDED.vibration,
                        rotational_speed = EXCLUDED.rotational_speed""",
                    [record[f] for f in FIELDS])
    finally:
        connection.close()
    print(f"API ingestion: {len(valid)} saved, {len(records) - len(valid)} rejected")