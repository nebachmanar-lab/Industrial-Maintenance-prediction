"""Training/prediction tests on synthetic data (no PostgreSQL needed)."""
import numpy as np
import pandas as pd
import pytest

pytest.importorskip("sklearn")
pytest.importorskip("joblib")

from pipeline import prediction as pr
from pipeline.ML import training as tn


def make_ai4i(n=3000, seed=0):
    rng = np.random.default_rng(seed)
    air = rng.normal(300, 2, n); proc = air + 10 + rng.normal(0, 1, n)
    rpm = rng.normal(1500, 150, n); torque = rng.normal(40, 10, n).clip(3)
    wear = rng.integers(0, 250, n).astype(float)
    hdf = ((proc - air) < 8.6) & (rpm < 1380)
    power = torque * rpm * 2 * np.pi / 60
    pwf = (power < 3500) | (power > 9000)
    osf = wear * torque > 11000
    df = pd.DataFrame({
        "udi": np.arange(n), "product_id": [f"L{i}" for i in range(n)],
        "type": rng.choice(["L", "M", "H"], n), "air_temp_k": air, "process_temp_k": proc,
        "rotational_speed_rpm": rpm, "torque_nm": torque, "tool_wear_min": wear,
        "temp_diff_k": proc - air, "power_w": power, "wear_torque": wear * torque,
        "machine_failure": (hdf | pwf | osf).astype(int)})
    return df


def make_sensors(n=2000, seed=1):
    rng = np.random.default_rng(seed)
    df = pd.DataFrame(rng.normal(size=(n, 8)), columns=tn.MODELS["sensor_anomaly"]["numeric"])
    df.insert(0, "datetime", pd.date_range("2020-01-01", periods=n, freq="s"))
    return df


@pytest.fixture()
def ml_dirs(tmp_path, monkeypatch):
    monkeypatch.setattr(tn, "DATA_DIR", tmp_path / "data")
    monkeypatch.setattr(tn, "MODEL_DIR", tmp_path / "models")
    monkeypatch.setattr(tn, "REPORT_DIR", tmp_path / "reports")
    (tmp_path / "data").mkdir()
    return tmp_path


def write_split(name, df):
    train, test = tn.split_frame(name, df)
    train.to_csv(tn.DATA_DIR / f"{name}_train.csv", index=False)
    test.to_csv(tn.DATA_DIR / f"{name}_test.csv", index=False)
    return train, test


def test_split_is_stratified_and_disjoint(ml_dirs):
    df = make_ai4i()
    train, test = tn.split_frame("machine_failure", df)
    assert len(train) + len(test) == len(df)
    assert set(train.udi).isdisjoint(set(test.udi))
    assert abs(train.machine_failure.mean() - test.machine_failure.mean()) < 0.01


def test_sensor_split_is_chronological(ml_dirs):
    train, test = tn.split_frame("sensor_anomaly", make_sensors())
    assert train.datetime.max() < test.datetime.min()


def test_label_columns_are_never_features():
    spec = tn.MODELS["machine_failure"]
    banned = {"twf", "hdf", "pwf", "osf", "rnf", "failure_mode_count", "label_inconsistent",
              "udi", "product_id", "machine_failure"}
    assert banned.isdisjoint(tn.features(spec))


def test_classifier_trains_and_beats_random(ml_dirs):
    write_split("machine_failure", make_ai4i())
    tn.train_model("machine_failure", fast=True)
    import json
    m = json.loads((tn.REPORT_DIR / "machine_failure_metrics.json").read_text())
    assert (tn.MODEL_DIR / "machine_failure.pkl").exists()
    assert m["test"]["roc_auc"] > 0.9
    assert m["test"]["pr_auc"] > 3 * m["test"]["base_rate"]
    assert "machine_failure" in (tn.REPORT_DIR / "machine_failure_metrics.txt").read_text()


def test_pickle_predicts_and_flags_training_rows(ml_dirs):
    train, test = write_split("machine_failure", make_ai4i())
    tn.train_model("machine_failure", fast=True)
    bundle = pr.load_bundle("machine_failure")
    res = pr.build_result("machine_failure", bundle, pd.concat([train, test]), "batch")
    assert res.score.between(0, 1).all()
    assert set(res.risk_level) <= {"high", "medium", "low"}
    assert (res.alert == (res.score >= bundle["threshold"])).all()
    assert res.loc[:len(train) - 1, "used_in_training"].all()
    assert not res.loc[len(train):, "used_in_training"].any()


def test_anomaly_model_false_alarm_rate_and_detection(ml_dirs):
    write_split("sensor_anomaly", make_sensors())
    import json
    tn.train_model("sensor_anomaly", fast=True)
    m = json.loads((tn.REPORT_DIR / "sensor_anomaly_metrics.json").read_text())
    assert m["test_false_alarm_rate"] < 0.05
    assert m["synthetic_detection_rate"]["shift_5_std"] > m["test_false_alarm_rate"]
    bundle = pr.load_bundle("sensor_anomaly")
    df = make_sensors(50, seed=5)
    df.iloc[0, 1:] += 10
    s = pr.score_frame(bundle, df)
    assert s.alert.iloc[0]


def test_missing_values_do_not_crash(ml_dirs):
    write_split("machine_failure", make_ai4i())
    tn.train_model("machine_failure", fast=True)
    bundle = pr.load_bundle("machine_failure")
    df = make_ai4i(20, seed=9)
    df.loc[0, "torque_nm"] = None
    df.loc[1, "type"] = None
    assert len(pr.score_frame(bundle, df)) == 20


def test_scoring_works_without_the_target_column(ml_dirs):
    """In production the table to score has no label column in the query."""
    write_split("machine_failure", make_ai4i())
    tn.train_model("machine_failure", fast=True)
    bundle = pr.load_bundle("machine_failure")
    df = make_ai4i(30, seed=11).drop(columns=["machine_failure"])
    res = pr.build_result("machine_failure", bundle, df, "stream", event_ids=[f"e{i}" for i in range(30)])
    assert len(res) == 30 and res.row_key.iloc[0] == "stream:e0"


def test_evaluation_report_is_written(ml_dirs):
    pytest.importorskip("matplotlib")
    from pipeline.ML import evaluation as ev
    write_split("machine_failure", make_ai4i())
    write_split("sensor_anomaly", make_sensors())
    tn.train_model("machine_failure", fast=True)
    tn.train_model("sensor_anomaly", fast=True)
    only = {k: v for k, v in tn.MODELS.items() if k != "equipment_fault"}
    tn.MODELS, saved = only, tn.MODELS
    try:
        rows = ev.run_evaluation()
    finally:
        tn.MODELS = saved
    assert len(rows) == 2
    assert (tn.REPORT_DIR / "summary.md").exists()
    assert (tn.REPORT_DIR / "figures" / "machine_failure_roc_curve.png").stat().st_size > 1000
    assert (tn.REPORT_DIR / "figures" / "sensor_anomaly_stress_test.png").exists()