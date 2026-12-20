"""
Load step of the predictive-maintenance pipeline: transformed data -> PostgreSQL warehouse.

Reads what transformation wrote and loads it into the schema `industrial` (WAREHOUSE_SCHEMA)
of the database in DATABASE_URL:

    batch tables    operating_conditions, equipment_anomaly, sensor_measurements,
                    equipment_metadata, maintenance_history
                    one row set per ingestion batch (column _batch_id). Re-loading a batch
                    replaces that batch (delete + COPY in ONE transaction), never duplicates it.
    <name>_latest   a view per batch table: only the newest batch (use these in the dashboard)
    stream tables   stream_operating_conditions, stream_equipment_anomaly,
                    stream_sensor_measurements
                    one row per event (primary key _event_id); a re-delivered event is ignored.
    load_log        one row per loaded batch / stream file (the step's own audit trail)

Entry points (no required arguments, raise LoadError on failure):
    load_batch()    load_stream()

CLI (from the project root):
    python -m pipeline.load init                 # create schema, tables, views (idempotent)
    python -m pipeline.load batch [--force]
    python -m pipeline.load stream
    python -m pipeline.load summary              # row counts + last loads
    python -m pipeline.load reset --yes          # DROP the whole schema (careful)

Setup
    pip install psycopg2-binary
    set the connection (PowerShell):
        $env:DATABASE_URL = "postgresql://USER:PASSWORD@localhost:5432/maintanence_industry"
    A password with special characters (@ : / #) must be URL-encoded (@ -> %40).
"""
import argparse
import csv
import io
import json
import logging
import os

from pipeline import ingestion as ing
from pipeline import transformation as tr

logger = logging.getLogger(__name__)

DATABASE_URL = os.getenv("DATABASE_URL",
                         "postgresql://postgres:postgres@localhost:5432/maintanence_industry")
SCHEMA = os.getenv("WAREHOUSE_SCHEMA", "industrial")

BATCH_DATASETS = tr.BATCH_DATASETS


class LoadError(Exception):
    """Raised when data cannot be loaded into the warehouse."""


# =============================================================================
# TABLE DEFINITIONS (column name, PostgreSQL type)
# =============================================================================

BATCH_META = [("_batch_id", "text"), ("_ingested_at", "timestamptz"),
              ("_validated_at", "timestamptz"), ("_transformed_at", "timestamptz")]
STREAM_META = [("_event_id", "text"), ("_dataset", "text"), ("_source_offset", "bigint"),
               ("_epoch", "integer"), ("_emitted_at", "timestamptz"),
               ("_validated_at", "timestamptz"), ("_transformed_at", "timestamptz")]

DATA_COLUMNS = {
    "operating_conditions": [
        ("udi", "integer"), ("product_id", "text"), ("type", "text"),
        ("air_temp_k", "double precision"), ("process_temp_k", "double precision"),
        ("rotational_speed_rpm", "double precision"), ("torque_nm", "double precision"),
        ("tool_wear_min", "double precision"),
        ("machine_failure", "smallint"), ("twf", "smallint"), ("hdf", "smallint"),
        ("pwf", "smallint"), ("osf", "smallint"), ("rnf", "smallint"),
        ("temp_diff_k", "double precision"), ("power_w", "double precision"),
        ("wear_torque", "double precision"), ("failure_mode_count", "smallint"),
        ("label_inconsistent", "smallint"),
    ],
    "equipment_anomaly": [
        ("temperature", "double precision"), ("pressure", "double precision"),
        ("vibration", "double precision"), ("humidity", "double precision"),
        ("equipment", "text"), ("location", "text"), ("faulty", "smallint"),
    ],
    "sensor_measurements": [
        ("datetime", "timestamp"), ("accelerometer1_rms", "double precision"),
        ("accelerometer2_rms", "double precision"), ("current", "double precision"),
        ("pressure", "double precision"), ("temperature", "double precision"),
        ("thermocouple", "double precision"), ("voltage", "double precision"),
        ("volume_flow_rate_rms", "double precision"),
    ],
    "equipment_metadata": [
        ("tag_name", "text"), ("equipment_id", "text"), ("sensor_index", "integer"),
        ("description", "text"), ("server_name", "text"), ("units", "text"),
        ("building", "text"), ("production_line", "text"), ("equipment_type", "text"),
        ("variable_type", "text"), ("source_rows", "integer"),
    ],
    "maintenance_history": [
        ("equipment_id", "text"), ("work_order", "bigint"), ("building", "text"),
        ("region", "text"), ("order_type", "text"), ("work_order_description", "text"),
        ("operation_description", "text"), ("maintenance_work_center", "text"),
        ("operation_work_center", "text"), ("maintenance_activity_type", "text"),
        ("created_date", "date"), ("scheduled_start_date", "date"),
        ("scheduled_finish_date", "date"), ("actual_start_date", "date"),
        ("actual_finish_date", "date"), ("technical_completion_date", "date"),
        ("close_date", "date"), ("actual_work_hours", "double precision"),
        ("planned_work_hours", "double precision"), ("order_status", "text"),
        ("date_conflict", "smallint"), ("repair_days", "integer"),
        ("start_delay_days", "integer"), ("is_corrective", "smallint"),
    ],
}

INDEXES = {
    "operating_conditions": ["udi", "machine_failure"],
    "equipment_anomaly": ["faulty"],
    "sensor_measurements": ["datetime"],
    "equipment_metadata": ["equipment_id", "tag_name"],
    "maintenance_history": ["equipment_id", "created_date", "order_type"],
}

STREAM_DATASETS = ing.STREAM_DATASETS


def batch_columns(name):
    return DATA_COLUMNS[name] + BATCH_META


def stream_columns(name):
    return DATA_COLUMNS[name] + STREAM_META


def stream_table(name):
    return f"stream_{name}"


# =============================================================================
# CONNECTION AND SCHEMA
# =============================================================================

def connect():
    try:
        import psycopg2
    except ImportError as error:
        raise LoadError("psycopg2 is not installed: pip install psycopg2-binary") from error
    try:
        conn = psycopg2.connect(DATABASE_URL, connect_timeout=10)
    except psycopg2.OperationalError as error:
        raise LoadError(f"cannot connect to the database (check DATABASE_URL and that "
                        f"PostgreSQL is running and the database exists): {error}") from error
    conn.set_client_encoding("UTF8")
    return conn


def _ident(*parts):
    from psycopg2 import sql
    return sql.SQL(".").join(sql.Identifier(p) for p in parts)


def _create_table(cur, table, columns, primary_key=None):
    from psycopg2 import sql
    parts = [sql.SQL("{} {}").format(sql.Identifier(c), sql.SQL(t)) for c, t in columns]
    if primary_key:
        parts.append(sql.SQL("PRIMARY KEY ({})").format(sql.Identifier(primary_key)))
    cur.execute(sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
        _ident(SCHEMA, table), sql.SQL(", ").join(parts)))


def ensure_schema(cur):
    """Create schema, tables, indexes and views if they do not exist (idempotent)."""
    from psycopg2 import sql
    cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA)))
    _create_table(cur, "load_log", [
        ("id", "bigserial PRIMARY KEY"), ("dataset", "text NOT NULL"), ("mode", "text NOT NULL"),
        ("batch_id", "text NOT NULL"), ("signature", "text"), ("rows_loaded", "bigint"),
        ("loaded_at", "timestamptz NOT NULL DEFAULT now()"),
    ])
    for name in BATCH_DATASETS:
        _create_table(cur, name, batch_columns(name))
        for column in INDEXES.get(name, []):
            cur.execute(sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} ({})").format(
                sql.Identifier(f"idx_{name}_{column}"), _ident(SCHEMA, name), sql.Identifier(column)))
        cur.execute(sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} ({})").format(
            sql.Identifier(f"idx_{name}__batch_id"), _ident(SCHEMA, name), sql.Identifier("_batch_id")))
        cur.execute(sql.SQL(
            "CREATE OR REPLACE VIEW {} AS SELECT * FROM {} "
            "WHERE _batch_id = (SELECT max(_batch_id) FROM {})").format(
            _ident(SCHEMA, f"{name}_latest"), _ident(SCHEMA, name), _ident(SCHEMA, name)))
    for name in STREAM_DATASETS:
        _create_table(cur, stream_table(name), stream_columns(name), primary_key="_event_id")


def init_schema():
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            ensure_schema(cur)
    finally:
        conn.close()
    logger.info("[load] schema '%s' ready", SCHEMA)
    return {"status": "READY", "schema": SCHEMA}


def reset_schema():
    from psycopg2 import sql
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(SCHEMA)))
    finally:
        conn.close()
    logger.info("[load] schema '%s' dropped", SCHEMA)
    return {"status": "DROPPED", "schema": SCHEMA}


# =============================================================================
# HELPERS
# =============================================================================

def _check_columns(table, file_columns, expected):
    known = {c for c, _ in expected}
    extra = [c for c in file_columns if c not in known]
    if extra:
        raise LoadError(
            f"{table}: the file has columns the table does not have: {extra}. "
            f"If the transformation changed, run: python -m pipeline.load reset --yes, "
            f"then load again.")


def _copy_sql(table, columns, target=None):
    from psycopg2 import sql
    return sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv, HEADER true)").format(
        target or _ident(SCHEMA, table), sql.SQL(", ").join(sql.Identifier(c) for c in columns))


def _read_header_and_batch(path):
    """Header columns and the _batch_id value of the first data row."""
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        first = next(reader, None)
    batch_value = first[header.index("_batch_id")] if first and "_batch_id" in header else path.stem
    return header, batch_value


def records_to_csv(records):
    """List of dicts (JSON events) -> (csv text with header, column list). None -> empty (NULL)."""
    columns = []
    for rec in records:
        for key in rec:
            if key not in columns:
                columns.append(key)
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer)
    writer.writerow(columns)
    for rec in records:
        writer.writerow(["" if rec.get(c) is None else rec[c] for c in columns])
    return buffer.getvalue(), columns


def _log(cur, dataset, mode, batch_id, signature, rows):
    from psycopg2 import sql
    cur.execute(sql.SQL(
        "INSERT INTO {} (dataset, mode, batch_id, signature, rows_loaded) VALUES (%s, %s, %s, %s, %s)"
    ).format(_ident(SCHEMA, "load_log")), (dataset, mode, batch_id, signature, rows))


# =============================================================================
# BATCH LOAD
# =============================================================================

def load_dataset_batch(name, force=False):
    from psycopg2 import sql
    files = sorted(tr.transformed_dir("batch", name).glob("*.csv"))
    if not files:
        raise LoadError(f"{name}: no transformed batch found (run transformation first)")
    path = files[-1]
    stat = path.stat()
    signature = f"{stat.st_mtime_ns}:{stat.st_size}"

    header, batch_value = _read_header_and_batch(path)
    _check_columns(name, header, batch_columns(name))

    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            ensure_schema(cur)
            if not force:
                cur.execute(sql.SQL(
                    "SELECT 1 FROM {} WHERE dataset = %s AND mode = 'batch' AND batch_id = %s "
                    "AND signature = %s LIMIT 1").format(_ident(SCHEMA, "load_log")),
                    (name, path.stem, signature))
                if cur.fetchone():
                    logger.info("[load-batch] %s already loaded -> skipped", name)
                    return {"dataset": name, "status": "SKIPPED"}

            # replace this batch atomically: delete + COPY + log commit together or not at all
            cur.execute(sql.SQL("DELETE FROM {} WHERE _batch_id = %s").format(_ident(SCHEMA, name)),
                        (batch_value,))
            with open(path, encoding="utf-8", newline="") as f:
                cur.copy_expert(_copy_sql(name, header).as_string(conn), f)
            cur.execute(sql.SQL("SELECT count(*) FROM {} WHERE _batch_id = %s").format(
                _ident(SCHEMA, name)), (batch_value,))
            rows = cur.fetchone()[0]
            _log(cur, name, "batch", path.stem, signature, rows)
            cur.execute(sql.SQL("ANALYZE {}").format(_ident(SCHEMA, name)))
    except LoadError:
        raise
    except Exception as error:
        raise LoadError(f"{name}: load failed and was rolled back: {error}") from error
    finally:
        conn.close()

    logger.info("[load-batch] %s: %d rows loaded (batch %s)", name, rows, batch_value)
    return {"dataset": name, "status": "LOADED", "rows": rows, "batch_id": batch_value}


def load_batch(datasets=None, force=False):
    """Load the latest transformed batch of every dataset. Tries all, then raises if any failed."""
    results, failures = [], []
    for name in datasets or BATCH_DATASETS:
        try:
            results.append(load_dataset_batch(name, force=force))
        except Exception as error:
            logger.exception("[load-batch] %s failed", name)
            failures.append(f"{name}: {error}")
    if failures:
        raise LoadError("Batch load failed -> " + " | ".join(failures))
    return results


# =============================================================================
# STREAM LOAD
# =============================================================================
# Loads the transformed JSONL micro-batches that were not loaded yet (watermark = last file
# name, kept in load_log). The primary key _event_id makes a re-delivery harmless.

def load_dataset_stream(name):
    from psycopg2 import sql
    files = sorted(tr.transformed_dir("stream", name).glob("*.jsonl"))
    table = stream_table(name)
    expected = stream_columns(name)

    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            ensure_schema(cur)
            cur.execute(sql.SQL("SELECT max(batch_id) FROM {} WHERE dataset = %s AND mode = 'stream'")
                        .format(_ident(SCHEMA, "load_log")), (name,))
            watermark = cur.fetchone()[0]
        new_files = [f for f in files if watermark is None or f.name > watermark]
        if not new_files:
            return {"dataset": name, "status": "NOTHING_NEW", "files": 0}

        inserted = events = 0
        for path in new_files:
            with open(path, encoding="utf-8") as f:
                records = [json.loads(line) for line in f if line.strip()]
            with conn, conn.cursor() as cur:               # one transaction per file
                if records:
                    text, columns = records_to_csv(records)
                    _check_columns(table, columns, expected)
                    cur.execute(sql.SQL(
                        "CREATE TEMP TABLE stg (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP")
                        .format(_ident(SCHEMA, table)))
                    cur.copy_expert(_copy_sql(table, columns, target=sql.Identifier("stg")).as_string(conn),
                                    io.StringIO(text))
                    col_list = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
                    cur.execute(sql.SQL(
                        "INSERT INTO {} ({}) SELECT {} FROM stg ON CONFLICT (_event_id) DO NOTHING")
                        .format(_ident(SCHEMA, table), col_list, col_list))
                    inserted += cur.rowcount
                    events += len(records)
                _log(cur, name, "stream", path.name, None, len(records))
    except LoadError:
        raise
    except Exception as error:
        raise LoadError(f"{name}: stream load failed: {error}") from error
    finally:
        conn.close()

    logger.info("[load-stream] %s: %d file(s), %d events, %d new rows", name, len(new_files), events, inserted)
    return {"dataset": name, "status": "LOADED", "files": len(new_files), "events": events,
            "new_rows": inserted}


def load_stream(datasets=None):
    results, failures = [], []
    for name in datasets or STREAM_DATASETS:
        try:
            results.append(load_dataset_stream(name))
        except Exception as error:
            logger.exception("[load-stream] %s failed", name)
            failures.append(f"{name}: {error}")
    if failures:
        raise LoadError("Stream load failed -> " + " | ".join(failures))
    return results


# =============================================================================
# SUMMARY
# =============================================================================

def show_summary():
    from psycopg2 import sql
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            ensure_schema(cur)
            print(f"\nschema: {SCHEMA}\n")
            for table in BATCH_DATASETS + [stream_table(n) for n in STREAM_DATASETS]:
                cur.execute(sql.SQL("SELECT count(*) FROM {}").format(_ident(SCHEMA, table)))
                print(f"  {table:36} {cur.fetchone()[0]:>10} rows")
            cur.execute(sql.SQL(
                "SELECT loaded_at, dataset, mode, batch_id, rows_loaded FROM {} "
                "ORDER BY id DESC LIMIT 12").format(_ident(SCHEMA, "load_log")))
            rows = cur.fetchall()
            print("\nlast loads:")
            for loaded_at, dataset, mode, batch_id, n in rows:
                print(f"  {loaded_at:%Y-%m-%d %H:%M:%S}  {mode:6} {dataset:22} {n:>9}  {batch_id}")
    finally:
        conn.close()


# =============================================================================
# COMMAND LINE
# =============================================================================

def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Load step (PostgreSQL warehouse)")
    sub = parser.add_subparsers(dest="mode", required=True)
    sub.add_parser("init", help="create schema, tables and views")
    b = sub.add_parser("batch", help="load the latest transformed batches")
    b.add_argument("--datasets", nargs="*", default=None)
    b.add_argument("--force", action="store_true", help="reload even if already loaded")
    s = sub.add_parser("stream", help="load new transformed stream micro-batches")
    s.add_argument("--datasets", nargs="*", default=None)
    sub.add_parser("summary", help="row counts and last loads")
    r = sub.add_parser("reset", help="DROP the whole schema")
    r.add_argument("--yes", action="store_true", help="confirm the drop")

    args = parser.parse_args()
    if args.mode == "init":
        print(init_schema())
    elif args.mode == "batch":
        for result in load_batch(args.datasets, force=args.force):
            print(result)
    elif args.mode == "stream":
        for result in load_stream(args.datasets):
            print(result)
    elif args.mode == "summary":
        show_summary()
    else:
        if not args.yes:
            raise SystemExit("This drops every table in the schema. Re-run with --yes to confirm.")
        print(reset_schema())


if __name__ == "__main__":
    main()
