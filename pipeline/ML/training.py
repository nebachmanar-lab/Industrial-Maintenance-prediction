"""
Training step: build train/test CSVs from PostgreSQL, train the 3 models, save .pkl.

  machine_failure   AI4I operating_conditions -> probability that a machine fails
  equipment_fault   equipment_anomaly         -> probability that the equipment is faulty
  sensor_anomaly    sensor_measurements (SKAB) -> unsupervised anomaly score (IsolationForest)

No-cheating rules
  * The test set is cut BEFORE anything is learned and is never used to pick the algorithm
    or the alert threshold (those use 5-fold cross-validation on train only).
  * machine_failure never sees twf/hdf/pwf/osf/rnf, failure_mode_count, label_inconsistent
    (they ARE the label), nor udi / product_id (identifiers).
  * sensor_anomaly is split by time (first 80% train, last 20% test). It has no fault labels,
    so its metrics are a false-alarm rate on held-out normal data plus a SYNTHETIC injection
    check, clearly labelled as such.

Outputs (under <project>/ml/)
  data/<model>_train.csv, data/<model>_test.csv
  models/<model>.pkl           joblib bundle: fitted pipeline + threshold + metadata
  reports/<model>_metrics.txt / .json

CLI (from the project root)
  python -m pipeline.ML.training all [--models machine_failure ...] [--fast]
  python -m pipeline.ML.training prepare     # PostgreSQL -> train/test CSV only
  python -m pipeline.ML.training train       # CSV -> models + metrics only
  python -m pipeline.ML.training metrics     # print the saved metrics

Needs: pip install scikit-learn joblib   (and psycopg2-binary to read PostgreSQL)
"""

import argparse
import sys
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from pipeline import load
from pipeline.ingestion import PROJECT_ROOT


log = logging.getLogger("ml")

ML_DIR = Path(os.getenv("ML_DIR", PROJECT_ROOT / "ml"))
DATA_DIR = ML_DIR / "data"
MODEL_DIR = ML_DIR / "models"
REPORT_DIR = ML_DIR / "reports"

RANDOM_STATE = 42
TEST_SIZE = 0.20


class TrainingError(Exception):
    """Raised when a model cannot be trained."""


# =============================================================================
# MODEL SPECIFICATIONS
# =============================================================================

MODELS = {
    "machine_failure": {
        "kind": "classifier",
        "table": "operating_conditions",
        "target": "machine_failure",
        "numeric": ["air_temp_k", "process_temp_k", "rotational_speed_rpm", "torque_nm",
                    "tool_wear_min", "temp_diff_k", "power_w", "wear_torque"],
        "categorical": ["type"],
        "extras": [("udi", "integer"), ("product_id", "text")],
        "description": "probability that the machine fails",
    },
    "equipment_fault": {
        "kind": "classifier",
        "table": "equipment_anomaly",
        "target": "faulty",
        "numeric": ["temperature", "pressure", "vibration", "humidity"],
        "categorical": ["equipment", "location"],
        "extras": [],
        "description": "probability that the equipment is faulty",
    },
    "sensor_anomaly": {
        "kind": "anomaly",
        "table": "sensor_measurements",
        "target": None,
        "numeric": ["accelerometer1_rms", "accelerometer2_rms", "current", "pressure",
                    "temperature", "thermocouple", "voltage", "volume_flow_rate_rms"],
        "categorical": [],
        "extras": [("datetime", "timestamp")],
        "time_col": "datetime",
        "description": "how unusual the sensor reading is (higher = more unusual)",
    },
}


def features(spec):
    return spec["numeric"] + spec["categorical"]


# =============================================================================
# READING FROM POSTGRESQL
# =============================================================================

def read_table(table, columns):
    """Read some columns of a warehouse table/view into a DataFrame."""
    from psycopg2 import sql
    conn = load.connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(sql.SQL("SELECT {} FROM {}").format(
                sql.SQL(", ").join(sql.Identifier(c) for c in columns),
                load._ident(load.SCHEMA, table)))
            rows = cur.fetchall()
    finally:
        conn.close()
    return pd.DataFrame(rows, columns=columns)


def read_model_source(name, table=None):
    """Latest batch of the source table, with the columns the model needs."""
    spec = MODELS[name]
    columns = [e[0] for e in spec["extras"]] + features(spec)
    if spec["target"]:
        columns.append(spec["target"])
    return read_table(table or f"{spec['table']}_latest", columns)


def clean_types(df, spec):
    """PostgreSQL NULLs arrive as None: make numeric columns numeric, text columns np.nan."""
    df = df.copy()
    for c in spec["numeric"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    for c in spec["categorical"]:
        df[c] = df[c].astype(object).where(df[c].notna(), np.nan)
    if spec.get("target") and spec["target"] in df.columns:
        df[spec["target"]] = pd.to_numeric(df[spec["target"]], errors="coerce")
    if spec.get("time_col"):
        df[spec["time_col"]] = pd.to_datetime(df[spec["time_col"]], errors="coerce")
    return df


def row_keys(df, spec):
    """Stable 64-bit fingerprint of the feature values (to know if a row was in train)."""
    cols = features(spec)
    s = pd.DataFrame(index=df.index)
    for c in spec["numeric"]:
        s[c] = pd.to_numeric(df[c], errors="coerce").round(4)
    for c in spec["categorical"]:
        s[c] = df[c]
    return pd.util.hash_pandas_object(s[cols].astype(str), index=False).to_numpy(dtype="uint64")


# =============================================================================
# TRAIN / TEST SPLIT  (done first, before any learning)
# =============================================================================

def split_frame(name, df):
    """Return (train, test). Classifiers: stratified random 80/20. Sensors: by time."""
    spec = MODELS[name]
    df = clean_types(df, spec)
    if spec["kind"] == "classifier":
        from sklearn.model_selection import train_test_split
        df = df.dropna(subset=[spec["target"]])
        df = df[df[spec["target"]].isin([0, 1])].copy()
        df[spec["target"]] = df[spec["target"]].astype(int)
        if df[spec["target"]].nunique() < 2:
            raise TrainingError(f"{name}: the target has only one class")
        train, test = train_test_split(df, test_size=TEST_SIZE, random_state=RANDOM_STATE,
                                       stratify=df[spec["target"]])
        return train.sort_index(), test.sort_index()
    df = df.dropna(subset=[spec["time_col"]]).sort_values(spec["time_col"])
    cut = int(len(df) * (1 - TEST_SIZE))
    return df.iloc[:cut].copy(), df.iloc[cut:].copy()


def read_split(name):
    spec = MODELS[name]
    paths = [DATA_DIR / f"{name}_train.csv", DATA_DIR / f"{name}_test.csv"]
    for p in paths:
        if not p.exists():
            raise TrainingError(f"{p} not found: run python -m pipeline.ML.training prepare")
    frames = []
    for p in paths:
        df = pd.read_csv(p, float_precision="round_trip")
        frames.append(clean_types(df, spec))
    return frames



# =============================================================================
# PREPROCESSING AND METRICS
# =============================================================================

def make_preprocessor(spec):
    from sklearn.compose import ColumnTransformer
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OneHotEncoder, StandardScaler
    parts = [("num", Pipeline([("imp", SimpleImputer(strategy="median")),
                               ("sc", StandardScaler())]), spec["numeric"])]
    if spec["categorical"]:
        parts.append(("cat", Pipeline([
            ("imp", SimpleImputer(strategy="most_frequent")),
            ("oh", OneHotEncoder(handle_unknown="ignore"))]), spec["categorical"]))
    return ColumnTransformer(parts)


# =============================================================================

def classifier_metrics(y, p, threshold):
    from sklearn.metrics import (average_precision_score, brier_score_loss, confusion_matrix,
                                 f1_score, fbeta_score, precision_score, recall_score,
                                 roc_auc_score)
    y = np.asarray(y).astype(int)
    pred = (np.asarray(p) >= threshold).astype(int)
    tn, fp, fn, tp = confusion_matrix(y, pred, labels=[0, 1]).ravel()
    return {
        "rows": int(len(y)), "positives": int(y.sum()), "base_rate": float(y.mean()),
        "threshold": float(threshold),
        "roc_auc": float(roc_auc_score(y, p)),
        "pr_auc": float(average_precision_score(y, p)),
        "brier": float(brier_score_loss(y, p)),
        "precision": float(precision_score(y, pred, zero_division=0)),
        "recall": float(recall_score(y, pred, zero_division=0)),
        "f1": float(f1_score(y, pred, zero_division=0)),
        "f2": float(fbeta_score(y, pred, beta=2, zero_division=0)),
        "tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp),
    }


def best_f2_threshold(y, p):
    """Alert threshold that maximises F2 (recall counts double: a missed failure is worse
    than a false alarm). Chosen on out-of-fold TRAIN predictions only."""
    from sklearn.metrics import precision_recall_curve
    precision, recall, thresholds = precision_recall_curve(y, p)
    precision, recall = precision[:-1], recall[:-1]
    f2 = np.where(precision + recall > 0,
                  5 * precision * recall / np.maximum(4 * precision + recall, 1e-12), 0.0)
    return float(thresholds[int(np.argmax(f2))])



# =============================================================================
# TRAINING HELPERS
# =============================================================================

def prepare_model(name):
    """PostgreSQL -> ml/data/<name>_train.csv and _test.csv (the split is made here, first)."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    df = read_model_source(name)
    if df.empty:
        raise TrainingError(f"{name}: source table {MODELS[name]['table']} is empty "
                            f"(run python -m pipeline.load batch first)")
    train, test = split_frame(name, df)
    train.to_csv(DATA_DIR / f"{name}_train.csv", index=False)
    test.to_csv(DATA_DIR / f"{name}_test.csv", index=False)
    log.info("[prepare] %s: %d train rows, %d test rows", name, len(train), len(test))
    return {"train_rows": len(train), "test_rows": len(test)}


def fit_classifier(name, candidate_fn, fast=False):
    """Pick the best candidate by 5-fold CV on train, choose the threshold on out-of-fold
    train predictions, fit on all train, evaluate ONCE on test. Returns (bundle, metrics)."""
    from sklearn.base import clone
    from sklearn.inspection import permutation_importance
    from sklearn.model_selection import StratifiedKFold, cross_val_predict, cross_validate
    spec = MODELS[name]
    train, test = read_split(name)
    target, cols = spec["target"], features(spec)
    X_tr, y_tr = train[cols], train[target].astype(int)
    X_te, y_te = test[cols], test[target].astype(int)
    if y_tr.sum() < 10 or y_te.sum() < 3:
        raise TrainingError(f"{name}: too few positive examples to train/evaluate")

    cv = StratifiedKFold(n_splits=5, shuffle=True, random_state=RANDOM_STATE)
    cv_table = {}
    for algo, pipe in candidate_fn(spec, fast).items():
        res = cross_validate(pipe, X_tr, y_tr, cv=cv, scoring=["average_precision", "roc_auc"])
        cv_table[algo] = {"cv_pr_auc": float(res["test_average_precision"].mean()),
                          "cv_roc_auc": float(res["test_roc_auc"].mean())}
        log.info("[train] %s %-20s CV PR-AUC %.3f  ROC-AUC %.3f", name, algo,
                 cv_table[algo]["cv_pr_auc"], cv_table[algo]["cv_roc_auc"])
    best = max(cv_table, key=lambda a: cv_table[a]["cv_pr_auc"])

    pipe = candidate_fn(spec, fast)[best]
    oof = cross_val_predict(clone(pipe), X_tr, y_tr, cv=cv, method="predict_proba")[:, 1]
    threshold = best_f2_threshold(y_tr, oof)

    pipe.fit(X_tr, y_tr)
    p_te = pipe.predict_proba(X_te)[:, 1]
    imp = permutation_importance(pipe, X_te, y_te, scoring="average_precision",
                                 n_repeats=5, random_state=RANDOM_STATE)
    importance = {c: float(v) for c, v in sorted(zip(cols, imp.importances_mean),
                                                 key=lambda t: -t[1])}
    metrics = {"algorithm": best, "candidates_cv": cv_table, "threshold": threshold,
               "train_rows": int(len(train)), "test_rows": int(len(test)),
               "test": classifier_metrics(y_te, p_te, threshold),
               "train_out_of_fold": classifier_metrics(y_tr, oof, threshold),
               "permutation_importance_test": importance}
    bundle = {
        "name": name, "kind": "classifier", "spec": spec, "pipeline": pipe,
        "algorithm": best, "threshold": threshold, "watch_threshold": threshold / 2,
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "train_keys": np.unique(row_keys(train, spec)),
        "sklearn_version": __import__("sklearn").__version__, "metrics": metrics,
    }
    return bundle, metrics


def save_model(name, bundle, metrics):
    """Write ml/models/<name>.pkl and ml/reports/<name>_metrics.(json|txt); return the text."""
    import joblib
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    joblib.dump(bundle, MODEL_DIR / f"{name}.pkl")
    (REPORT_DIR / f"{name}_metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    text = format_metrics(name, metrics)
    (REPORT_DIR / f"{name}_metrics.txt").write_text(text, encoding="utf-8")
    return text


def format_metrics(name, m):
    lines = [f"=== {name}: {MODELS[name]['description']} ===",
             f"algorithm: {m['algorithm']}   train rows: {m['train_rows']}   "
             f"test rows: {m['test_rows']}"]
    if MODELS[name]["kind"] == "classifier":
        lines.append("candidates (5-fold CV on train only):")
        for a, v in m["candidates_cv"].items():
            lines.append(f"  {a:22} PR-AUC {v['cv_pr_auc']:.3f}   ROC-AUC {v['cv_roc_auc']:.3f}")
        t = m["test"]
        lines += [
            f"alert threshold (chosen on train, max F2): {m['threshold']:.3f}",
            f"TEST  positives in test: {t['positives']} of {t['rows']} (base rate {t['base_rate']:.3f})",
            f"      ROC-AUC {t['roc_auc']:.3f}   PR-AUC {t['pr_auc']:.3f} "
            f"(random = {t['base_rate']:.3f})   Brier {t['brier']:.4f}",
            f"      precision {t['precision']:.3f}   recall {t['recall']:.3f}   "
            f"F1 {t['f1']:.3f}   F2 {t['f2']:.3f}",
            f"      confusion: TN {t['tn']}  FP {t['fp']}  FN {t['fn']}  TP {t['tp']}",
            "      feature importance (drop in PR-AUC when shuffled): " + ", ".join(
                f"{k} {v:.3f}" for k, v in list(m["permutation_importance_test"].items())[:5])]
    else:
        lines += [
            f"train period {m['train_period'][0]} -> {m['train_period'][1]}",
            f"test  period {m['test_period'][0]} -> {m['test_period'][1]}",
            f"alert threshold {m['alert_threshold']:.4f} (99th pct of train), "
            f"watch {m['watch_threshold']:.4f} (95th pct)",
            f"false alarm rate on held-out normal data: {m['test_false_alarm_rate']:.3%} "
            f"(train {m['train_false_alarm_rate']:.3%}, target ~1%)",
            "synthetic stress test (2 sensors shifted on 10% of test rows): " + ", ".join(
                f"{k} -> {v:.0%} detected" for k, v in m["synthetic_detection_rate"].items()),
            m["note"]]
    return "\n".join(lines) + "\n"


# =============================================================================
# PER-MODEL CANDIDATES AND TRAINING
# =============================================================================

def candidates(spec, fast=False):
    from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    estimators = {
        "logistic_regression": LogisticRegression(max_iter=2000),
        "random_forest": RandomForestClassifier(
            n_estimators=60 if fast else 300, min_samples_leaf=2, n_jobs=-1,
            random_state=RANDOM_STATE),
        "gradient_boosting": HistGradientBoostingClassifier(
            max_iter=60 if fast else 300, learning_rate=0.05, l2_regularization=1.0,
            early_stopping=False, random_state=RANDOM_STATE),
    }
    return {k: Pipeline([("prep", make_preprocessor(spec)), ("model", est)])
            for k, est in estimators.items()}


def fit_anomaly(fast=False):
    from sklearn.ensemble import IsolationForest
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler
    spec = MODELS["sensor_anomaly"]
    train, test = read_split("sensor_anomaly")
    cols = spec["numeric"]
    pipe = Pipeline([("imp", SimpleImputer(strategy="median")), ("sc", StandardScaler()),
                     ("model", IsolationForest(n_estimators=100 if fast else 300,
                                               random_state=RANDOM_STATE, n_jobs=-1))])
    pipe.fit(train[cols])

    def score(df):
        return -pipe.score_samples(df[cols])

    s_tr, s_te = score(train), score(test)
    alert_thr = float(np.quantile(s_tr, 0.99))
    watch_thr = float(np.quantile(s_tr, 0.95))

    # Synthetic stress test: shift 2 random sensors of 10% of the held-out rows by k std.
    rng = np.random.default_rng(RANDOM_STATE)
    std = train[cols].std(ddof=0).replace(0, 1.0)
    injected = {}
    for k in (2, 3, 5):
        t = test.copy()
        idx = rng.choice(len(t), size=max(1, len(t) // 10), replace=False)
        for i in idx:
            for c in rng.choice(cols, size=2, replace=False):
                t.iloc[i, t.columns.get_loc(c)] += k * std[c]
        flagged = score(t.iloc[idx]) >= alert_thr
        injected[f"shift_{k}_std"] = float(flagged.mean())

    metrics = {
        "algorithm": "isolation_forest",
        "note": ("The sensor data has no fault labels. test_false_alarm_rate is measured on "
                 "held-out NORMAL data; synthetic_detection_rate is a stress test with "
                 "artificially shifted sensors, not real faults."),
        "train_rows": int(len(train)), "test_rows": int(len(test)),
        "alert_threshold": alert_thr, "watch_threshold": watch_thr,
        "train_false_alarm_rate": float((s_tr >= alert_thr).mean()),
        "test_false_alarm_rate": float((s_te >= alert_thr).mean()),
        "test_watch_rate": float((s_te >= watch_thr).mean()),
        "synthetic_detection_rate": injected,
        "train_period": [str(train[spec["time_col"]].min()), str(train[spec["time_col"]].max())],
        "test_period": [str(test[spec["time_col"]].min()), str(test[spec["time_col"]].max())],
    }
    bundle = {
        "name": "sensor_anomaly", "kind": "anomaly", "spec": spec, "pipeline": pipe,
        "algorithm": "isolation_forest", "threshold": alert_thr, "watch_threshold": watch_thr,
        "train_end": str(train[spec["time_col"]].max()),
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "sklearn_version": __import__("sklearn").__version__, "metrics": metrics,
    }
    return bundle, metrics


def train_model(name, fast=False):
    """Train one model from the CSVs in ml/data, save pkl + metrics; return the report text."""
    if MODELS[name]["kind"] == "classifier":
        bundle, metrics = fit_classifier(name, candidates, fast=fast)
    else:
        bundle, metrics = fit_anomaly(fast=fast)
    return save_model(name, bundle, metrics)


def run_training(models=None, fast=False):
    """prepare + train every model (orchestrator entry point). Raises on failure."""
    out = {}
    for name in models or MODELS:
        prepare_model(name)
        out[name] = train_model(name, fast=fast)
    return out


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Training step")
    parser.add_argument("mode", choices=["prepare", "train", "all", "metrics"])
    parser.add_argument("--models", nargs="*", default=None, choices=list(MODELS))
    parser.add_argument("--fast", action="store_true", help="smaller models, for a quick test")
    args = parser.parse_args()
    names = args.models or list(MODELS)
    try:
        for name in names:
            if args.mode in ("prepare", "all"):
                prepare_model(name)
            if args.mode in ("train", "all"):
                print("\n" + train_model(name, fast=args.fast))
            if args.mode == "metrics":
                print((REPORT_DIR / f"{name}_metrics.txt").read_text(encoding="utf-8"))
    except (TrainingError, load.LoadError) as error:
        print(f"ERROR: {error}")
        sys.exit(1)


if __name__ == "__main__":
    main()