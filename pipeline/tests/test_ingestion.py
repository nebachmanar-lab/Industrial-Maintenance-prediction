import json

import pytest

from pipeline import ingestion as ing


@pytest.fixture
def env(tmp_path, monkeypatch):
    data, lake = tmp_path / "data", tmp_path / "lake"
    data.mkdir()
    monkeypatch.setattr(ing, "DATA_DIR", data)
    monkeypatch.setattr(ing, "LAKE_DIR", lake)

    rows = ["datetime;Accelerometer1RMS;Volume Flow RateRMS"]  # SKAB style ';'
    rows += [f"2020-03-09 10:14:{i:02d};0.0{i};32.{i}" for i in range(25)]
    (data / "Timestamped Sensor Measurements.csv").write_text("\n".join(rows))
    (data / "Industrial Operating Conditions & Failure Records.csv").write_text(
        "UDI,Type,Torque\n" + "\n".join(f"{i},L,{40+i}" for i in range(10)))
    (data / "equipment_anomaly_data.csv").write_text(
        "temperature,pressure,faulty\n" + "\n".join(f"{70+i},{30+i},0" for i in range(10)))
    (data / "Equipment & Sensor Metadata.csv").write_text("Tag_name,Units\nT1,C\nT2,bar\n")
    (data / "Industrial Maintenance History.csv").write_text("Equipment_ID,WorkOrder\nE1,W1\n")
    return data, lake


def test_batch_ingests_all_and_adds_lineage(env):
    assert {r["status"] for r in ing.ingest_batch()} == {"INGESTED"}
    latest = ing.get_latest_batch("sensor_measurements")
    assert latest["rows"] == 25
    assert "Accelerometer1RMS" in latest["columns"]
    header = open(latest["path"], encoding="utf-8").readline()
    assert "_batch_id" in header and "_ingested_at" in header


def test_batch_is_idempotent_and_force_works(env):
    ing.ingest_batch()
    assert {r["status"] for r in ing.ingest_batch()} == {"SKIPPED"}
    assert {r["status"] for r in ing.ingest_batch(force=True)} == {"INGESTED"}


def test_batch_reports_missing_file(env):
    data, _ = env
    (data / "Industrial Maintenance History.csv").unlink()
    with pytest.raises(ing.IngestionError, match="maintenance_history"):
        ing.ingest_batch()
    assert ing.get_latest_batch("operating_conditions")


def test_stream_advances_offset_and_wraps(env):
    a = ing.emit_micro_batch("sensor_measurements", batch_size=10)
    b = ing.emit_micro_batch("sensor_measurements", batch_size=10)
    c = ing.emit_micro_batch("sensor_measurements", batch_size=10)
    assert (a["events"], b["events"], c["events"]) == (10, 10, 5)
    assert c["next_offset"] == 25

    wrapped = ing.emit_micro_batch("sensor_measurements", batch_size=10)
    event = json.loads(open(wrapped["path"], encoding="utf-8").readline())
    assert event["_epoch"] == 1 and event["_source_offset"] == 0


def test_stream_without_loop_stops(env):
    for _ in range(2):
        ing.emit_micro_batch("equipment_anomaly", batch_size=5, loop=False)
    assert ing.emit_micro_batch("equipment_anomaly", batch_size=5, loop=False)["status"] == "EXHAUSTED"


def test_ingest_stream_all_datasets_and_faults(env):
    results = ing.ingest_stream(fault_rate=1.0)
    assert {r["dataset"] for r in results} == set(ing.STREAM_DATASETS)
    assert all(r["events"] >= 10 for r in results)


def test_non_streamable_dataset_rejected(env):
    with pytest.raises(ing.IngestionError):
        ing.emit_micro_batch("equipment_metadata")
