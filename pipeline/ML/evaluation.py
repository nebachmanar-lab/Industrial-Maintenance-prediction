"""
Evaluation report: figures and tables for the three saved models (for the project report).

Loads ml/models/<model>.pkl and ml/data/<model>_test.csv (the held-out test set), recomputes
the metrics from the saved model, and writes under ml/reports/:
  summary.md / summary.csv                      one table with every model
  figures/<model>_confusion_matrix.png          classifiers
  figures/<model>_roc_curve.png, _pr_curve.png  classifiers
  figures/<model>_score_distribution.png        classifiers (by true class) / sensors (train vs test)
  figures/<model>_feature_importance.png        classifiers
  figures/<model>_candidates.png                CV comparison of the candidate algorithms
  figures/sensor_anomaly_stress_test.png        synthetic detection rates

  python -m pipeline.ML.evaluation

Needs: pip install matplotlib
"""

import csv
import json
import logging
import sys

import numpy as np

from pipeline.ML import training as tn

log = logging.getLogger("evaluation")

FIG_DIR = None  # set in run_evaluation (depends on tn.REPORT_DIR)


def _plt():
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError as error:
        raise tn.TrainingError("matplotlib is not installed: pip install matplotlib") from error
    return plt


def _save(fig, name):
    path = FIG_DIR / name
    fig.tight_layout()
    fig.savefig(path, dpi=160)
    import matplotlib.pyplot as plt
    plt.close(fig)
    return path


def _bundle(name):
    import joblib
    path = tn.MODEL_DIR / f"{name}.pkl"
    if not path.exists():
        raise tn.TrainingError(f"{path} not found: run python -m pipeline.ML.training all")
    return joblib.load(path)


# -----------------------------------------------------------------------------
# classifiers
# -----------------------------------------------------------------------------

def evaluate_classifier(name):
    from sklearn.metrics import (auc, precision_recall_curve, roc_curve)
    plt = _plt()
    bundle = _bundle(name)
    spec = tn.MODELS[name]
    _, test = tn.read_split(name)
    y = test[spec["target"]].astype(int).to_numpy()
    p = bundle["pipeline"].predict_proba(test[tn.features(spec)])[:, 1]
    thr = bundle["threshold"]
    m = tn.classifier_metrics(y, p, thr)
    stored = bundle["metrics"]["test"]
    if abs(m["pr_auc"] - stored["pr_auc"]) > 1e-6:
        log.warning("[eval] %s: recomputed PR-AUC differs from the training report", name)

    # confusion matrix
    cm = np.array([[m["tn"], m["fp"]], [m["fn"], m["tp"]]])
    fig, ax = plt.subplots(figsize=(4.6, 4))
    ax.imshow(cm, cmap="Blues")
    for i in range(2):
        for j in range(2):
            ax.text(j, i, f"{cm[i, j]}\n({cm[i, j] / cm[i].sum():.1%} of row)", ha="center",
                    va="center", color="white" if cm[i, j] > cm.max() / 2 else "black")
    ax.set_xticks([0, 1], ["no alert", "alert"])
    ax.set_yticks([0, 1], ["normal", "positive"])
    ax.set_xlabel("predicted"); ax.set_ylabel("actual")
    ax.set_title(f"{name}: confusion matrix (test, threshold {thr:.2f})")
    _save(fig, f"{name}_confusion_matrix.png")

    # ROC
    fpr, tpr, _ = roc_curve(y, p)
    fig, ax = plt.subplots(figsize=(4.6, 4))
    ax.plot(fpr, tpr, label=f"model (AUC {auc(fpr, tpr):.3f})")
    ax.plot([0, 1], [0, 1], "--", color="grey", label="random")
    ax.set_xlabel("false positive rate"); ax.set_ylabel("true positive rate (recall)")
    ax.set_title(f"{name}: ROC curve (test)"); ax.legend(loc="lower right")
    _save(fig, f"{name}_roc_curve.png")

    # precision-recall
    pr, rc, th = precision_recall_curve(y, p)
    fig, ax = plt.subplots(figsize=(4.6, 4))
    ax.plot(rc, pr, label=f"model (PR-AUC {m['pr_auc']:.3f})")
    ax.axhline(m["base_rate"], ls="--", color="grey", label=f"random ({m['base_rate']:.3f})")
    ax.plot([m["recall"]], [m["precision"]], "o", color="crimson", label="chosen threshold")
    ax.set_xlabel("recall"); ax.set_ylabel("precision")
    ax.set_title(f"{name}: precision-recall (test)"); ax.legend(loc="lower left")
    _save(fig, f"{name}_pr_curve.png")

    # score distribution by class
    fig, ax = plt.subplots(figsize=(6, 3.6))
    bins = np.linspace(0, 1, 41)
    ax.hist(p[y == 0], bins=bins, alpha=0.7, label="normal", color="#4c78a8")
    ax.hist(p[y == 1], bins=bins, alpha=0.7, label="positive", color="#e45756")
    ax.axvline(thr, color="black", ls="--", label=f"alert threshold {thr:.2f}")
    ax.set_yscale("log"); ax.set_xlabel("predicted probability"); ax.set_ylabel("rows (log)")
    ax.set_title(f"{name}: score distribution (test)"); ax.legend()
    _save(fig, f"{name}_score_distribution.png")

    # feature importance
    imp = stored_importance = bundle["metrics"]["permutation_importance_test"]
    items = sorted(imp.items(), key=lambda t: t[1])
    fig, ax = plt.subplots(figsize=(6, 3.8))
    ax.barh([k for k, _ in items], [v for _, v in items], color="#4c78a8")
    ax.set_xlabel("drop in PR-AUC when the feature is shuffled")
    ax.set_title(f"{name}: feature importance (test)")
    _save(fig, f"{name}_feature_importance.png")

    # candidates
    cand = bundle["metrics"]["candidates_cv"]
    fig, ax = plt.subplots(figsize=(6, 3.6))
    xs = np.arange(len(cand)); w = 0.38
    ax.bar(xs - w / 2, [v["cv_pr_auc"] for v in cand.values()], w, label="PR-AUC")
    ax.bar(xs + w / 2, [v["cv_roc_auc"] for v in cand.values()], w, label="ROC-AUC")
    ax.set_xticks(xs, [k.replace("_", "\n") for k in cand]); ax.set_ylim(0, 1.05)
    ax.set_title(f"{name}: candidate algorithms (5-fold CV on train; chosen: "
                 f"{bundle['algorithm'].replace('_', ' ')})", fontsize=9)
    ax.legend(loc="lower right")
    _save(fig, f"{name}_candidates.png")

    return {"model": name, "algorithm": bundle["algorithm"], "task": "classifier",
            "train_rows": bundle["metrics"]["train_rows"], "test_rows": m["rows"],
            "positives_in_test": m["positives"], "threshold": round(thr, 4),
            "roc_auc": round(m["roc_auc"], 4), "pr_auc": round(m["pr_auc"], 4),
            "precision": round(m["precision"], 4), "recall": round(m["recall"], 4),
            "f1": round(m["f1"], 4), "f2": round(m["f2"], 4), "brier": round(m["brier"], 5),
            "tn": m["tn"], "fp": m["fp"], "fn": m["fn"], "tp": m["tp"]}


# -----------------------------------------------------------------------------
# sensor anomaly
# -----------------------------------------------------------------------------

def evaluate_anomaly(name):
    plt = _plt()
    bundle = _bundle(name)
    spec = tn.MODELS[name]
    train, test = tn.read_split(name)
    cols = spec["numeric"]
    pipe = bundle["pipeline"]
    s_tr, s_te = -pipe.score_samples(train[cols]), -pipe.score_samples(test[cols])
    thr, watch = bundle["threshold"], bundle["watch_threshold"]
    m = bundle["metrics"]

    fig, ax = plt.subplots(figsize=(6.4, 3.8))
    bins = np.linspace(min(s_tr.min(), s_te.min()), max(s_tr.max(), s_te.max()), 50)
    ax.hist(s_tr, bins=bins, alpha=0.6, density=True, label="train (normal)", color="#4c78a8")
    ax.hist(s_te, bins=bins, alpha=0.6, density=True, label="test (normal, later period)",
            color="#f58518")
    ax.axvline(watch, color="goldenrod", ls="--", label=f"watch {watch:.3f}")
    ax.axvline(thr, color="crimson", ls="--", label=f"alert {thr:.3f}")
    ax.set_xlabel("anomaly score (higher = more unusual)"); ax.set_ylabel("density")
    ax.set_title(f"{name}: score distribution"); ax.legend()
    _save(fig, f"{name}_score_distribution.png")

    fig, ax = plt.subplots(figsize=(7, 3.4))
    ax.plot(test[spec["time_col"]], s_te, lw=0.7, color="#4c78a8")
    ax.axhline(thr, color="crimson", ls="--", label="alert threshold")
    ax.axhline(watch, color="goldenrod", ls="--", label="watch threshold")
    ax.set_title(f"{name}: score over the test period"); ax.set_ylabel("anomaly score")
    ax.legend(loc="upper right"); fig.autofmt_xdate()
    _save(fig, f"{name}_scores_over_time.png")

    det = m["synthetic_detection_rate"]
    labels = ["no shift\n(false alarms)"] + [k.replace("shift_", "+").replace("_std", " std")
                                            for k in det]
    vals = [m["test_false_alarm_rate"]] + list(det.values())
    fig, ax = plt.subplots(figsize=(5.6, 3.6))
    ax.bar(labels, vals, color=["#9d9d9d"] + ["#e45756"] * len(det))
    for i, v in enumerate(vals):
        ax.text(i, v + 0.01, f"{v:.1%}", ha="center")
    ax.set_ylim(0, max(vals) * 1.25 + 0.02); ax.set_ylabel("share flagged as alert")
    ax.set_title("sensor_anomaly: synthetic stress test (NOT real faults)", fontsize=9)
    _save(fig, f"{name}_stress_test.png")

    return {"model": name, "algorithm": bundle["algorithm"], "task": "anomaly (no labels)",
            "train_rows": m["train_rows"], "test_rows": m["test_rows"],
            "threshold": round(thr, 4),
            "false_alarm_rate_test": round(m["test_false_alarm_rate"], 4),
            "detect_shift_2_std": round(det["shift_2_std"], 4),
            "detect_shift_3_std": round(det["shift_3_std"], 4),
            "detect_shift_5_std": round(det["shift_5_std"], 4)}


# -----------------------------------------------------------------------------
# tables
# -----------------------------------------------------------------------------

def write_tables(rows):
    cols = []
    for r in rows:
        for k in r:
            if k not in cols:
                cols.append(k)
    with open(FIG_DIR.parent / "summary.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)
    lines = ["# Model evaluation summary (held-out test sets)\n"]
    clf = [r for r in rows if r["task"] == "classifier"]
    if clf:
        keys = ["model", "algorithm", "train_rows", "test_rows", "positives_in_test", "threshold",
                "roc_auc", "pr_auc", "precision", "recall", "f1", "f2", "brier",
                "tn", "fp", "fn", "tp"]
        lines += ["## Classifiers\n", "| " + " | ".join(keys) + " |",
                  "|" + "---|" * len(keys)]
        lines += ["| " + " | ".join(str(r[k]) for k in keys) + " |" for r in clf]
    ano = [r for r in rows if r["task"] != "classifier"]
    if ano:
        keys = list(ano[0])
        lines += ["\n## Anomaly detector (no fault labels; stress test is synthetic)\n",
                  "| " + " | ".join(keys) + " |", "|" + "---|" * len(keys)]
        lines += ["| " + " | ".join(str(r[k]) for k in keys) + " |" for r in ano]
    (FIG_DIR.parent / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_evaluation():
    """Write figures and tables to ml/reports. Raises on failure."""
    global FIG_DIR
    FIG_DIR = tn.REPORT_DIR / "figures"
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    rows = []
    for name, spec in tn.MODELS.items():
        rows.append(evaluate_classifier(name) if spec["kind"] == "classifier"
                    else evaluate_anomaly(name))
        log.info("[eval] %s done", name)
    write_tables(rows)
    return rows


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        rows = run_evaluation()
    except tn.TrainingError as error:
        print(f"ERROR: {error}")
        sys.exit(1)
    print((FIG_DIR.parent / "summary.md").read_text(encoding="utf-8"))
    print(f"figures: {FIG_DIR}")


if __name__ == "__main__":
    main()
