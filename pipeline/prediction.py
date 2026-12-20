"""
Prediction step: load the .pkl models, score the data in PostgreSQL, write the results back.

Reads   industrial.<table>_latest (batch) and industrial.stream_<table> (stream)
Writes  industrial.pred_machine_failure, pred_equipment_fault, pred_sensor_anomaly
        industrial.v_alerts      (view: every row that raised an alert, all models)
        industrial.pred_run_log  (audit)

Each prediction table is fully replaced on every run (one transaction), so re-running is safe.
Each row carries its input features, a score, a risk level (high / medium / low), an alert flag
and `used_in_training` (True if the model saw that row while learning: the dashboard should
show honest numbers, so filter on used_in_training = false when judging the model).

  risk_level  high    score >= alert threshold  (alert = true)
              medium  score >= watch threshold
              low     otherwise

CLI (from the project root)
  python -m pipeline.prediction run        # score everything, write to PostgreSQL
  python -m pipeline.prediction summary    # counts per risk level and the latest alerts

Using a model on its own:
  import joblib, pandas as pd
  from pipeline.prediction import score_frame
  bundle = joblib.load("ml/models/machine_failure.pkl")
  scores = score_frame(bundle, df)    # df has the feature columns -> DataFrame with
                                      # score, risk_level, alert
"""

import argparse
import io
import logging
import sys
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from pipeline import load
from pipeline.ML import training as tn

log = logging.getLogger("prediction")


class PredictionError(Exception):
    """Raised when predictions cannot be produced or stored."""


# =============================================================================
# SCORING (pure: no database)
# =============================================================================

def load_bundle(name):
    import joblib
    path = tn.MODEL_DIR / f"{name}.pkl"
    if not path.exists():
        raise PredictionError(f"{path} not found: run python -m pipeline.ML.training all")
    bundle = joblib.load(path)
    import sklearn
    if bundle.get("sklearn_version") != sklearn.__version__:
        log.warning("[predict] %s was trained with scikit-learn %s, now %s: retrain if you "
                    "see errors", name, bundle.get("sklearn_version"), sklearn.__version__)
    return bundle


def score_frame(bundle, df):
    """Return a DataFrame (same index as df) with score, risk_level, alert."""
    spec = bundle["spec"]
    df = tn.clean_types(df, spec)
    X = df[tn.features(spec)]
    pipe = bundle["pipeline"]
    if bundle["kind"] == "classifier":
        score = pipe.predict_proba(X)[:, 1]
    else:
        score = -pipe.score_samples(X)
    alert = score >= bundle["threshold"]
    risk = np.where(alert, "high", np.where(score >= bundle["watch_threshold"], "medium", "low"))
    return pd.DataFrame({"score": score, "risk_level": risk, "alert": alert}, index=df.index)


def used_in_training(bundle, df):
    spec = bundle["spec"]
    df = tn.clean_types(df, spec)
    if bundle["kind"] == "classifier":
        return np.isin(tn.row_keys(df, spec), bundle["train_keys"])
    return (df[spec["time_col"]] <= pd.Timestamp(bundle["train_end"])).to_numpy()


def build_result(name, bundle, df, source, event_ids=None):
    """Features + extras + predictions for one source (batch or stream)."""
    spec = bundle["spec"]
    df = tn.clean_types(df.reset_index(drop=True), spec)
    out = pd.DataFrame({"source": [source] * len(df)})
    if event_ids is not None:
        out["event_id"] = list(event_ids)
        out["row_key"] = ["stream:" + str(e) for e in out["event_id"]]
    else:
        out["event_id"] = None
        out["row_key"] = ["batch:" + str(i + 1) for i in range(len(df))]
    for col, _ in spec["extras"]:
        out[col] = df[col]
    for col in tn.features(spec):
        out[col] = df[col]
    s = score_frame(bundle, df)
    out["score"], out["risk_level"], out["alert"] = s["score"], s["risk_level"], s["alert"]
    out["used_in_training"] = used_in_training(bundle, df)
    out["model_name"] = name
    out["model_algorithm"] = bundle["algorithm"]
    return out


# =============================================================================
# DATABASE
# =============================================================================

def pred_table(name):
    return f"pred_{name}"


def pred_columns(name):
    spec = tn.MODELS[name]
    cols = [("source", "text"), ("row_key", "text"), ("event_id", "text")]
    cols += list(spec["extras"])
    cols += [(c, "double precision") for c in spec["numeric"]]
    cols += [(c, "text") for c in spec["categorical"]]
    cols += [("score", "double precision"), ("risk_level", "text"), ("alert", "boolean"),
             ("used_in_training", "boolean"), ("model_name", "text"),
             ("model_algorithm", "text"), ("predicted_at", "timestamptz")]
    return cols


def ensure_tables(cur):
    from psycopg2 import sql
    cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(load._ident(load.SCHEMA)))
    for name in tn.MODELS:
        load._create_table(cur, pred_table(name), pred_columns(name))
    load._create_table(cur, "pred_run_log", [
        ("run_at", "timestamptz"), ("model_name", "text"), ("source", "text"),
        ("rows_scored", "integer"), ("alerts", "integer")])
    s = load.SCHEMA.replace('"', '""')
    cur.execute(f'''
        CREATE OR REPLACE VIEW "{s}".v_alerts AS
        SELECT 'machine_failure' AS model, source, row_key,
               'machine ' || coalesce(product_id, '?') AS entity,
               score, risk_level, predicted_at, used_in_training
          FROM "{s}".pred_machine_failure WHERE alert
        UNION ALL
        SELECT 'equipment_fault', source, row_key,
               coalesce(equipment, '?') || ' @ ' || coalesce(location, '?'),
               score, risk_level, predicted_at, used_in_training
          FROM "{s}".pred_equipment_fault WHERE alert
        UNION ALL
        SELECT 'sensor_anomaly', source, row_key,
               'sensors @ ' || coalesce(datetime::text, '?'),
               score, risk_level, predicted_at, used_in_training
          FROM "{s}".pred_sensor_anomaly WHERE alert''')


def _copy_frame(cur, table, columns, df):
    from psycopg2 import sql
    buf = io.StringIO()
    df[columns].to_csv(buf, index=False, header=False)
    buf.seek(0)
    cur.copy_expert(sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv)").format(
        load._ident(load.SCHEMA, table),
        sql.SQL(", ").join(sql.Identifier(c) for c in columns)), buf)


def source_frames(name):
    """(source, DataFrame, event_ids) for the batch table and the stream table."""
    spec = tn.MODELS[name]
    cols = [e[0] for e in spec["extras"]] + tn.features(spec)
    frames = []
    batch = tn.read_table(f"{spec['table']}_latest", cols)
    if len(batch):
        frames.append(("batch", batch, None))
    stream = tn.read_table(load.stream_table(spec["table"]), ["_event_id"] + cols)
    if len(stream):
        frames.append(("stream", stream[cols], stream["_event_id"]))
    return frames


def run_prediction(models=None):
    """Score all sources with every model and store the results. Raises on failure."""
    now = datetime.now(timezone.utc)
    results = {}
    scored = {}
    for name in models or tn.MODELS:
        bundle = load_bundle(name)
        parts = [build_result(name, bundle, df, source, ev)
                 for source, df, ev in source_frames(name)]
        if not parts:
            raise PredictionError(f"{name}: no data in the warehouse (run the load step)")
        res = pd.concat(parts, ignore_index=True)
        res["predicted_at"] = now.isoformat()
        scored[name] = res

    conn = load.connect()
    try:
        with conn, conn.cursor() as cur:       # one transaction for all tables
            ensure_tables(cur)
            for name, res in scored.items():
                table = pred_table(name)
                cur.execute(f'DELETE FROM "{load.SCHEMA}"."{table}"')
                _copy_frame(cur, table, [c for c, _ in pred_columns(name)], res)
                for source, g in res.groupby("source"):
                    cur.execute(
                        f'INSERT INTO "{load.SCHEMA}".pred_run_log VALUES (%s, %s, %s, %s, %s)',
                        (now, name, source, int(len(g)), int(g["alert"].sum())))
                results[name] = {"rows": int(len(res)), "alerts": int(res["alert"].sum()),
                                 "high": int((res.risk_level == "high").sum()),
                                 "medium": int((res.risk_level == "medium").sum())}
                log.info("[predict] %s: %d rows, %d alerts", name, len(res), results[name]["alerts"])
    finally:
        conn.close()
    return results


def show_summary():
    conn = load.connect()
    try:
        with conn, conn.cursor() as cur:
            ensure_tables(cur)
            for name in tn.MODELS:
                cur.execute(f'''SELECT source, risk_level, used_in_training, count(*)
                                  FROM "{load.SCHEMA}"."{pred_table(name)}"
                                 GROUP BY 1,2,3 ORDER BY 1,2,3''')
                print(f"\n{pred_table(name)}")
                for source, risk, used, n in cur.fetchall():
                    print(f"  {source:7} {risk:7} used_in_training={used!s:5} {n:>8}")
            cur.execute(f'''SELECT model, source, entity, round(score::numeric, 3), risk_level
                              FROM "{load.SCHEMA}".v_alerts
                             WHERE NOT used_in_training
                             ORDER BY score DESC LIMIT 15''')
            print("\ntop alerts on rows the model did NOT train on:")
            for row in cur.fetchall():
                print("  ", *row)
    finally:
        conn.close()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Prediction step")
    sub = parser.add_subparsers(dest="mode", required=True)
    r = sub.add_parser("run")
    r.add_argument("--models", nargs="*", default=None, choices=list(tn.MODELS))
    sub.add_parser("summary")
    args = parser.parse_args()
    try:
        if args.mode == "run":
            for name, v in run_prediction(args.models).items():
                print({"model": name, **v})
        else:
            show_summary()
    except (PredictionError, tn.TrainingError, load.LoadError) as error:
        print(f"ERROR: {error}")
        sys.exit(1)


if __name__ == "__main__":
    main()
