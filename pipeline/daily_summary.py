"""Work orders of ONE day. The day is the logical date, so past days can be backfilled."""
from contextlib import closing

import psycopg2

from pipeline.load import DATABASE_URL


def daily_summary(day):
    with closing(psycopg2.connect(DATABASE_URL, connect_timeout=10)) as connection:
        with connection, connection.cursor() as cur:  # one transaction
            cur.execute("""CREATE TABLE IF NOT EXISTS industrial.daily_summary
                           (day date PRIMARY KEY, work_orders bigint)""")
            cur.execute("""
                INSERT INTO industrial.daily_summary
                SELECT %s, count(*) FROM industrial.maintenance_history_latest
                WHERE created_date = %s
                ON CONFLICT (day) DO UPDATE SET work_orders = EXCLUDED.work_orders
                RETURNING work_orders""", (day, day))
            print(f"Daily summary {day}: {cur.fetchone()[0]} work orders")