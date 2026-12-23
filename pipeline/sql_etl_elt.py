"""SQL ingestion, then the same summary built two ways: ETL (Python) and ELT (PostgreSQL)."""
from contextlib import closing
from statistics import mean

import psycopg2

from pipeline.load import DATABASE_URL


def run_sql(work):
    with closing(psycopg2.connect(DATABASE_URL, connect_timeout=10)) as connection:
        with connection, connection.cursor() as cursor:  # one transaction
            return work(cursor)


def ingest_sql():
    """Read machine information from a SQL source and UPSERT it into the warehouse."""
    def work(cur):
        # demo source database (schema "source"), standing in for the factory's system
        cur.execute("""
            CREATE SCHEMA IF NOT EXISTS source;
            CREATE SCHEMA IF NOT EXISTS industrial;
            CREATE TABLE IF NOT EXISTS source.machines (machine_id text PRIMARY KEY, location text);
            INSERT INTO source.machines VALUES
                ('M1','Line A'), ('M2','Line A'), ('M3','Line B'), ('M4','Line B'), ('M5','Line C')
            ON CONFLICT (machine_id) DO NOTHING;
            CREATE TABLE IF NOT EXISTS industrial.machines (machine_id text PRIMARY KEY, location text);
        """)
        cur.execute("SELECT machine_id, location FROM source.machines")
        rows = cur.fetchall()
        cur.executemany("""
            INSERT INTO industrial.machines VALUES (%s, %s)
            ON CONFLICT (machine_id) DO UPDATE SET location = EXCLUDED.location""", rows)
        print(f"SQL ingestion: {len(rows)} machines")
    run_sql(work)


def etl_summary():
    """ETL: extract, transform in Python, then load the result."""
    def work(cur):
        cur.execute("""CREATE TABLE IF NOT EXISTS industrial.summary_etl
                       (machine_id text PRIMARY KEY, location text, avg_temperature numeric)""")
        cur.execute("""SELECT m.machine_id, m.location, a.temperature
                       FROM industrial.api_measurements a
                       JOIN industrial.machines m USING (machine_id)""")
        groups = {}
        for machine_id, location, temperature in cur.fetchall():
            groups.setdefault((machine_id, location), []).append(temperature)
        for (machine_id, location), values in groups.items():
            cur.execute("""
                INSERT INTO industrial.summary_etl VALUES (%s, %s, round(%s::numeric, 2))
                ON CONFLICT (machine_id) DO UPDATE SET
                    location = EXCLUDED.location, avg_temperature = EXCLUDED.avg_temperature""",
                (machine_id, location, mean(values)))
        print(f"ETL: {len(groups)} rows")
    run_sql(work)


def elt_summary():
    """ELT: the raw data is already loaded, PostgreSQL does the transformation."""
    def work(cur):
        cur.execute("""CREATE TABLE IF NOT EXISTS industrial.summary_elt
                       (machine_id text PRIMARY KEY, location text, avg_temperature numeric)""")
        cur.execute("""
            INSERT INTO industrial.summary_elt
            SELECT m.machine_id, m.location, round(avg(a.temperature)::numeric, 2)
            FROM industrial.api_measurements a
            JOIN industrial.machines m USING (machine_id)
            GROUP BY m.machine_id, m.location
            ON CONFLICT (machine_id) DO UPDATE SET
                location = EXCLUDED.location, avg_temperature = EXCLUDED.avg_temperature""")
        print(f"ELT: {cur.rowcount} rows")
    run_sql(work)