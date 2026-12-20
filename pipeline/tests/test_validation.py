import json
import random

import pandas as pd
import pytest

from pipeline import ingestion as ing
from pipeline import validation as val

OP = ["UDI", "Product ID", "Type", "Air temperature [K]", "Process temperature [K]",
      "Rotational speed [rpm]", "Torque [Nm]", "Tool wear [min]", "Machine failure",
      "TWF", "HDF", "PWF", "OSF", "RNF"]
MAINT = ["Location (building number)", "Region", "WorkOrder", "Equipment_ID", "OrderType",
         "WorkOrderDescription", "OperationDescription", "MaintenanceWorkCenter",
         "OperationWorkCenter", "Maintenance_activity_type", "CreatedDate",
         "ScheduledStartDate", "ScheduledFinishDate", "ActualStartDate", "ActualFinishDate",
         "TechnicalCompletionDate", "CloseData", "ActualWork", "PlannedWork", "OrderStatus"]


def op_row(i, **over):
    row = dict(zip(OP, [i, f"L{47180 + i:05d}", "L", 298.1, 308.6, 1551, 42.8, 0, 0, 0, 0, 0, 0, 0]))
    row.update(over)
    return row


def maint_row(i, **over):
    row = dict(zip(MAINT, ["B02", "NORTH", 20000000 + i, "P-101", "CM", "Pump alarm", "Replace seal",
                           "MECH_B", "MECH_A", "CM01", "2021-06-13", "2021-06-14", "2021-06-15",
                           "2021-06-14", "2021-06-15", "2021-06-15", "2021-06-16", 13.5, 11.8, "TECO"]))
    row.update(over)
    return row


def write(path, rows):
    pd.DataFrame(rows).to_csv(path, index=False)


def build(data, op_rows):
    write(data / "Industrial Operating Conditions & Failure Records.csv", op_rows)
    write(data / "equipment_anomaly_data.csv", [
        dict(temperature=70 + i, pressure=25.0, vibration=-0.4 if i == 0 else 1.2, humidity=50, equipment="Turbine",
             location="Atlanta", faulty="0.0") for i in range(10)])
    write(data / "Timestamped Sensor Measurements.csv", [
        {"datetime": f"2020-02-08 13:30:{i:02d}", "Accelerometer1RMS": 0.2, "Accelerometer2RMS": 0.27,
         "Current": 2.1, "Pressure": -0.27, "Temperature": 90.6, "Thermocouple": 26.8,
         "Voltage": 238.8, "Volume Flow RateRMS": 122.6} for i in range(10)])
    write(data / "Equipment & Sensor Metadata.csv", [
        dict(Tag_name=f"tag_{i}", Server_name="OPC_02", Description="desc", Units="bar", Building="B02",
             Production_line="LINE_E", Equipment_ID="P-101", Equipment_type="Pump", Variable_type="Analog")
        for i in range(5)])
    write(data / "Industrial Maintenance History.csv", [maint_row(i) for i in range(8)]
          + [maint_row(8, ScheduledStartDate="2021-06-41"),     # warn: lenient column
             maint_row(9, WorkOrder="-20000027.0"),             # warn: lenient column
             maint_row(10, Equipment_ID=""),                    # error: strict column
             maint_row(11, CreatedDate="2021-13-45")])          # error: strict column


@pytest.fixture
def env(tmp_path, monkeypatch):
    data = tmp_path / "data"
    data.mkdir()
    monkeypatch.setattr(ing, "DATA_DIR", data)
    monkeypatch.setattr(ing, "LAKE_DIR", tmp_path / "lake")
    return data


def run_batch(env, op_rows):
    build(env, op_rows)
    ing.ingest_batch()
    return val.validate_batch(force=True)


def result_for(results, name):
    return next(r for r in results if r["dataset"] == name)


def test_clean_and_dirty_batches(env):
    results = run_batch(env, [op_row(i) for i in range(1, 21)])
    assert result_for(results, "operating_conditions")["rejected"] == 0
    assert result_for(results, "equipment_anomaly")["rejected"] == 0   # negative vibration only warns
    maintenance = result_for(results, "maintenance_history")
    assert (maintenance["valid"], maintenance["rejected"]) == (10, 2)

    q = pd.read_csv(next((ing.LAKE_DIR / "quarantine/batch/maintenance_history").glob("*.csv")),
                    dtype=str, keep_default_na=False)
    reasons = " ".join(q["_reject_reason"])
    assert "Equipment_ID:null" in reasons and "CreatedDate:invalid_date" in reasons

    report = json.loads(next((ing.LAKE_DIR / "validation_reports").glob("maintenance_history_*.json")).read_text())
    assert report["warnings"]["ScheduledStartDate:invalid_date"] == 1
    assert report["warnings"]["WorkOrder:pattern"] == 1

    valid = next((ing.LAKE_DIR / "validated/batch/maintenance_history").glob("*.csv"))
    assert "_validated_at" in open(valid, encoding="utf-8").readline()


def test_exact_duplicates_are_dropped_not_rejected(env):
    rows = [op_row(i) for i in range(1, 21)] + [op_row(3)]       # identical copy of row 3
    results = run_batch(env, rows)
    op = result_for(results, "operating_conditions")
    assert (op["duplicates_dropped"], op["valid"], op["rejected"]) == (1, 20, 0)


def test_stale_quarantine_removed_when_contract_is_loosened(env, monkeypatch):
    run_batch(env, [op_row(i, Type="X") if i == 1 else op_row(i) for i in range(1, 21)])
    folder = ing.LAKE_DIR / "quarantine/batch/operating_conditions"
    assert len(list(folder.glob("*.csv"))) == 1

    monkeypatch.setitem(val.CONTRACTS["operating_conditions"]["columns"]["Type"],
                        "allowed", ["L", "M", "H", "X"])
    val.validate_batch(datasets=["operating_conditions"], force=True)   # same batch, new contract
    assert not list(folder.glob("*.csv"))


def test_row_level_rules_on_operating_conditions(env):
    rows = [op_row(i) for i in range(1, 21)]
    rows[0] = op_row(1, Type="X")                       # not allowed
    rows[1] = op_row(2, **{"Torque [Nm]": ""})           # required missing
    rows[2] = op_row(3, **{"Machine failure": "2"})      # not binary
    rows[3] = op_row(3)                                  # duplicate UDI + Product ID
    rows[4] = op_row(5, **{"Tool wear [min]": -4})       # impossible
    rows[5] = op_row(6, RNF=1)                           # inconsistent but only a warning
    results = run_batch(env, rows)
    assert result_for(results, "operating_conditions")["rejected"] == 5

    report = json.loads(next((ing.LAKE_DIR / "validation_reports").glob("operating_conditions_*.json")).read_text())
    assert report["warnings"]["machine_failure_inconsistent"] == 1
    assert report["errors"]["duplicate_key:UDI"] == 1


def test_threshold_and_schema_failures(env):
    bad = [op_row(i, Type="X") if i <= 12 else op_row(i) for i in range(1, 21)]  # 60% rejected
    build(env, bad)
    ing.ingest_batch()
    with pytest.raises(val.ValidationError, match="operating_conditions"):
        val.validate_batch(datasets=["operating_conditions"], force=True)

    write(env / "equipment_anomaly_data.csv", [dict(temperature=1, pressure=1)])
    ing.ingest_batch(datasets=["equipment_anomaly"], force=True)
    with pytest.raises(val.ValidationError, match="missing columns"):
        val.validate_batch(datasets=["equipment_anomaly"], force=True)


def test_batch_validation_is_idempotent(env):
    build(env, [op_row(i) for i in range(1, 21)])
    ing.ingest_batch()
    val.validate_batch()
    assert {r["status"] for r in val.validate_batch()} == {"SKIPPED"}


def test_stream_validation_accounts_for_every_event(env):
    build(env, [op_row(i) for i in range(1, 101)])
    emitted = 0
    for _ in range(3):
        result = ing.emit_micro_batch("operating_conditions", batch_size=40,
                                      fault_rate=0.2, rng=random.Random(3))
        emitted += result["events"]

    out = val.validate_dataset_stream("operating_conditions")
    assert out["valid"] + out["rejected"] + out["duplicates_dropped"] == emitted
    assert out["rejected"] > 0 and out["valid"] > 0
    assert val.validate_dataset_stream("operating_conditions")["status"] == "NOTHING_NEW"

def test_placeholder_tokens_are_null_case_insensitive(env):
    rows = [maint_row(i) for i in range(8)] + [
        maint_row(8, Equipment_ID="n/a"), maint_row(9, Equipment_ID=" NA "),
        maint_row(10, Equipment_ID="-"), maint_row(11, Equipment_ID="Null"),
        maint_row(12, CreatedDate="n/a"), maint_row(13, OrderType="none")]
    build(env, [op_row(i) for i in range(1, 21)])
    write(env / "Industrial Maintenance History.csv", rows)
    ing.ingest_batch(force=True)
    out = result_for(val.validate_batch(datasets=["maintenance_history"], force=True),
                     "maintenance_history")
    assert (out["valid"], out["rejected"]) == (8, 6)
    report = json.loads(next((ing.LAKE_DIR / "validation_reports").glob("maintenance_history_*.json")).read_text())
    assert report["errors"]["Equipment_ID:null"] == 4
    assert report["errors"]["CreatedDate:null"] == 1
    assert "CreatedDate:invalid_date" not in report["errors"]


def test_dash_is_a_valid_unit_but_null_elsewhere(env):
    build(env, [op_row(i) for i in range(1, 21)])
    write(env / "Equipment & Sensor Metadata.csv", [
        dict(Tag_name="t1", Server_name="-", Description="d", Units="-", Building="B02",
             Production_line="LINE_E", Equipment_ID="P-101", Equipment_type="Pump", Variable_type="Text"),
        dict(Tag_name="t2", Server_name="s", Description="d", Units="n/a", Building="B02",
             Production_line="LINE_E", Equipment_ID="P-101", Equipment_type="Pump", Variable_type="Text")])
    ing.ingest_batch(force=True)
    val.validate_batch(datasets=["equipment_metadata"], force=True)
    valid = next((ing.LAKE_DIR / "validated/batch/equipment_metadata").glob("*.csv"))
    df = pd.read_csv(valid, dtype=str, keep_default_na=False)
    assert list(df["Units"]) == ["-", "n/a"]      # kept as-is; transformation nulls them
    assert val._null_mask(pd.Series(["-", "N/A", "Null"])).all()
    assert not val._null_mask(pd.Series(["-"]), keep=["-"]).any()


def test_date_columns_accept_known_shapes_and_reject_corrupted_ones():
    s = pd.Series(["2021-06-13", "2019/01/13", "25/09/2019", "20200307",   # valid shapes
                   "2019-1-009", "201-04-20", "20200-1-02", "2021-06-41",  # corrupted / impossible
                   "n/a", ""])
    typed, null, invalid = val._convert(s, "date")
    assert typed.notna().tolist() == [True, True, True, True] + [False] * 6
    assert invalid.tolist() == [False] * 4 + [True] * 4 + [False] * 2
    assert null.tolist() == [False] * 8 + [True] * 2
    assert typed.iloc[2] == pd.Timestamp("2019-09-25")           # slash dates are day-first


def test_alternative_date_format_is_valid_in_a_batch(env):
    build(env, [op_row(i) for i in range(1, 21)])
    write(env / "Industrial Maintenance History.csv",
          [maint_row(i) for i in range(8)]
          + [maint_row(8, CreatedDate="25/09/2019"),       # recoverable format -> kept
             maint_row(9, CreatedDate="2019-1-009")])      # corrupted -> quarantined
    ing.ingest_batch(force=True)
    out = result_for(val.validate_batch(datasets=["maintenance_history"], force=True), "maintenance_history")
    assert (out["valid"], out["rejected"]) == (9, 1)