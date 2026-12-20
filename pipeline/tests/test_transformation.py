import json

import pandas as pd
import pytest

from pipeline import ingestion as ing
from pipeline import transformation as tr
from pipeline import validation as val

META = ["_batch_id", "_ingested_at", "_validated_at"]


@pytest.fixture
def lake(tmp_path, monkeypatch):
    monkeypatch.setattr(ing, "LAKE_DIR", tmp_path / "lake")
    monkeypatch.setattr(tr, "VOCAB_MIN_COUNT", 3)          # tiny test files
    return tmp_path / "lake"


def put_validated(name, rows, batch="20260101T000000Z"):
    path = val.validated_dir("batch", name) / f"{batch}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(rows).astype(str)
    for m in META:
        df[m] = batch
    df["_source_file"] = "x.csv"
    df.to_csv(path, index=False)


def read_out(name):
    return pd.read_csv(next(tr.transformed_dir("batch", name).glob("*.csv")), dtype=str,
                       keep_default_na=False)


def maint(i, **over):
    row = {"Location (building number)": "B02", "Region": "NORTH", "WorkOrder": str(20000000 + i),
           "Equipment_ID": "P-101", "OrderType": "CM", "WorkOrderDescription": "Pump alarm",
           "OperationDescription": "Replace seal", "MaintenanceWorkCenter": "MECH_B",
           "OperationWorkCenter": "MECH_A", "Maintenance_activity_type": "CM01",
           "CreatedDate": "2021-06-13", "ScheduledStartDate": "2021-06-14",
           "ScheduledFinishDate": "2021-06-15", "ActualStartDate": "2021-06-14",
           "ActualFinishDate": "2021-06-16", "TechnicalCompletionDate": "2021-06-16",
           "CloseData": "2021-06-17", "ActualWork": "13.5", "PlannedWork": "11.8",
           "OrderStatus": "TECO"}
    row.update(over)
    return row


def test_homoglyphs_case_and_placeholders():
    s = pd.Series(["Analοg", "Sаfety", " OPC  SERVER ", "n/a", "-", "Null"])   # Greek o, Cyrillic a
    out = tr.clean_text(s)
    assert out.tolist()[:3] == ["Analog", "Safety", "OPC SERVER"]
    assert out.iloc[3:].isna().all()
    assert tr.clean_text(pd.Series(["-", "bar"]), keep=["-"]).tolist() == ["-", "bar"]


def test_canonical_forms():
    assert tr.canon_building(pd.Series(["Building 4", "b2", "B04", "BLDG-06", "X9"])).tolist() == \
        ["B04", "B02", "B04", "B06", "X9"]
    assert tr.canon_line(pd.Series(["line 4", "Line-b", "LINE_E"])).tolist() == ["LINE_4", "LINE_B", "LINE_E"]
    eq = tr.canon_equipment_id(pd.Series(["p101", "P_101", "r 01", "garbage", "P-523",
                                          "hx-2201a", "P-10234", "P/101", "garbage!!"]))
    assert eq.tolist()[:3] == ["P-101", "P-101", "R-01"] and eq.iloc[3] != eq.iloc[3]
    assert eq.tolist()[4:8] == ["P-523", "HX-2201A", "P-10234", "P/101"]   # long / unusual IDs survive
    assert eq.iloc[8] != eq.iloc[8]                                        # no digit / bad characters


def test_vocabulary_snapping_fixes_typos_and_drops_unknowns():
    counts = {"Centrifugal Pump": 500, "Motor": 400, "Filter": 300, "Centrifugal Pmup": 2, "Zzzz": 1}
    vocab = tr.build_vocabulary(pd.Series(counts).to_dict(), 1203, min_share=0.01, min_count=10)
    snapped, _ = tr.snap_to_vocabulary(pd.Series(["centrifugal pmup", "MOTOR", "zzzz", None]), vocab, {})
    assert snapped.tolist()[:2] == ["Centrifugal Pump", "Motor"]
    assert snapped.iloc[2] is None or snapped.iloc[2] != snapped.iloc[2]


def test_dates_accept_known_shapes_only():
    s = pd.Series(["2021-06-13", "2019/01/13", "25/09/2019", "20200307", "2019-1-009", "201-04-20",
                   "2021-06-41", None])
    parsed = val.parse_dates(s)
    assert parsed.notna().tolist() == [True, True, True, True, False, False, False, False]
    assert parsed.iloc[2] == pd.Timestamp("2019-09-25")      # day first


def test_maintenance_is_repaired_and_unrepairable_rows_are_quarantined(lake):
    rows = [maint(i) for i in range(30)] + [maint(i, **{"Location (building number)": "B04"}) for i in range(200, 205)]
    rows += [
        maint(100, WorkOrder="-20000127.0", Region="north", OrderStatus="teco"),
        maint(101, WorkOrder="2000000000", ActualWork="-32.4"),
        maint(102, CreatedDate="25/09/2019", ActualFinishDate="20210616", Equipment_ID="p101"),
        maint(103, Equipment_ID="garbage!!"),
        maint(104, ActualStartDate="2021-06-20", ActualFinishDate="2021-06-16"),   # finish < start
        maint(105, **{"Location (building number)": "Building 4"}),
    ]
    put_validated("maintenance_history", rows)
    out = tr.transform_batch(["maintenance_history"], force=True)[0]
    assert (out["rows_in"], out["rejected"], out["rows_out"]) == (41, 1, 40)

    df = read_out("maintenance_history").set_index("work_order", drop=False)
    assert "20000127" in df.index                                  # sign and .0 repaired
    assert df.loc["20000127", "region"] == "NORTH"                 # case folded to the category
    assert df.loc["20000127", "order_status"] == "TECO"
    row = df[df["created_date"] == "2019-09-25"].iloc[0]           # DD/MM/YYYY normalised
    assert row["equipment_id"] == "P-101" and row["actual_finish_date"] == "2021-06-16"
    conflict = df[df["date_conflict"] == "1"].iloc[0]
    assert conflict["repair_days"] == ""                           # negative duration not trusted
    assert (df["building"] == "B04").sum() == 6          # 5 genuine + "Building 4"
    assert df["is_corrective"].eq("1").all()
    big = df[df["work_order"] == ""].iloc[0]                       # 10-digit outlier -> missing
    assert big["actual_work_hours"] == "32.4"                      # sign repaired

    q = pd.read_csv(next(tr.quarantine_dir("maintenance_history").glob("*.csv")), dtype=str)
    assert q["_reject_reason"].tolist() == ["equipment_id:missing_or_unparseable"]
    report = json.loads(next(tr.report_dir().glob("maintenance_history_*.json")).read_text())
    assert report["repairs"]["WorkOrder:repaired"] >= 1


def test_metadata_variants_collapse_to_one_row_per_tag(lake):
    base = dict(Description="d", Units="bar", Building="B02", Production_line="LINE_E",
                Equipment_ID="P-101", Equipment_type="Centrifugal Pump", Variable_type="Analog",
                Server_name="OPC_SERVER_02")
    rows = [dict(base, Tag_name=f"tag_{i}") for i in range(20)]
    rows += [dict(base, Tag_name="TAG_1", Variable_type="Anаlog", Units="n/a"),     # Cyrillic a, placeholder
             dict(base, Tag_name="tag-2", Equipment_ID="p101", Building="Building 2"),
             dict(base, Tag_name="tag_3", Units="-", Server_name="opc_server_02")]
    put_validated("equipment_metadata", rows)
    tr.transform_batch(["equipment_metadata"], force=True)
    df = read_out("equipment_metadata")
    assert df["tag_name"].is_unique and len(df) == 20
    assert set(df["variable_type"]) == {"Analog"}
    assert set(df["building"]) == {"B02"} and set(df["equipment_id"]) == {"P-101"}
    assert set(df["server_name"]) == {"OPC_SERVER_02"}
    assert int(df.set_index("tag_name").loc["tag_1", "source_rows"]) == 2       # TAG_1 merged into tag_1


def test_small_datasets_and_label_flag(lake):
    op = {"UDI": "1", "Product ID": "L47181", "Type": "L", "Air temperature [K]": "298.1",
          "Process temperature [K]": "308.6", "Rotational speed [rpm]": "1551",
          "Torque [Nm]": "42.8", "Tool wear [min]": "0", "Machine failure": "0",
          "TWF": "0", "HDF": "0", "PWF": "0", "OSF": "0", "RNF": "1"}
    put_validated("operating_conditions", [op, dict(op, UDI="2", **{"Product ID": "L47182", "RNF": "0"})])
    tr.transform_batch(["operating_conditions"], force=True)
    df = read_out("operating_conditions")
    assert list(df["label_inconsistent"]) == ["1", "0"]        # RNF=1 but Machine failure=0
    assert round(float(df.loc[0, "temp_diff_k"]), 1) == 10.5
    assert round(float(df.loc[0, "power_w"]), 1) == 6951.6


def test_batch_is_idempotent_and_reruns_after_revalidation(lake):
    put_validated("equipment_anomaly", [dict(temperature="70", pressure="25", vibration="1.2",
                                             humidity="50", equipment="Turbine", location="Atlanta", faulty="0.0")])
    assert tr.transform_batch(["equipment_anomaly"])[0]["status"] == "TRANSFORMED"
    assert tr.transform_batch(["equipment_anomaly"])[0]["status"] == "SKIPPED"
    path = next(val.validated_dir("batch", "equipment_anomaly").glob("*.csv"))
    path.write_text(path.read_text())                            # validation --force rewrote the file
    import os, time
    os.utime(path, (time.time() + 5, time.time() + 5))
    assert tr.transform_batch(["equipment_anomaly"])[0]["status"] == "TRANSFORMED"


def test_stream_transformation_is_incremental(lake):
    folder = val.validated_dir("stream", "sensor_measurements")
    folder.mkdir(parents=True)
    def event(sec, eid):
        return {"datetime": f"2020-02-08 13:30:{sec:02d}", "Accelerometer1RMS": "0.2", "Accelerometer2RMS": "0.27",
                "Current": "2.1", "Pressure": "0.3", "Temperature": "90.6", "Thermocouple": "26.8",
                "Voltage": "238.8", "Volume Flow RateRMS": "122.6", "_event_id": eid}
    (folder / "20260101T000001Z.jsonl").write_text("\n".join(json.dumps(event(s, f"e{s}")) for s in (5, 3)))
    first = tr.transform_stream(["sensor_measurements"])[0]
    assert (first["status"], first["events"]) == ("TRANSFORMED", 2)
    assert tr.transform_stream(["sensor_measurements"])[0]["status"] == "NOTHING_NEW"
    out = pd.read_json(next(tr.transformed_dir("stream", "sensor_measurements").glob("*.jsonl")), lines=True)
    assert out["_event_id"].tolist() == ["e3", "e5"]              # sorted by time, event id kept
    assert "volume_flow_rate_rms" in out.columns


def test_failed_threshold_still_writes_report_with_raw_values(lake):
    rows = [maint(i) for i in range(5)] + [maint(i, Equipment_ID="???") for i in range(10, 30)]
    put_validated("maintenance_history", rows)
    with pytest.raises(tr.TransformationError, match="maintenance_history"):
        tr.transform_batch(["maintenance_history"], force=True)
    report = json.loads(next(tr.report_dir().glob("maintenance_history_*.json")).read_text())
    assert report["status"] == "FAILED_THRESHOLD"
    assert report["top_rejected_values"]["equipment_id:missing_or_unparseable"] == {"???": 20}
    q = pd.read_csv(next(tr.quarantine_dir("maintenance_history").glob("*.csv")), dtype=str)
    assert set(q["raw_Equipment_ID"]) == {"???"}                  # original values kept
    assert not list(tr.transformed_dir("batch", "maintenance_history").glob("*.csv"))

def test_equipment_id_leading_sign_and_sensor_suffix():
    s = pd.Series(["-P102_90", "P-101_55", "p101_03", "DRY-01", "-P576", "K-201"])
    assert tr.canon_equipment_id(s).tolist() == ["P-102", "P-101", "P-101", "DRY-01", "P-576", "K-201"]
    assert tr.equipment_sensor_index(s).tolist()[:4] == [90, 55, 3, pd.NA] or \
        list(tr.equipment_sensor_index(s).fillna(-1)) == [90, 55, 3, -1, -1, -1]


def test_typo_variants_are_not_categories_and_swaps_are_repaired():
    counts = {"Analog": 129000, "Text": 41000, "Discrete": 9000, "Aalog": 600, "Anlog": 550,
              "Tetx": 240, "Txet": 230, "PM": 123000, "PDM": 13000, "EAST": 65000, "EAT": 700, "WEST": 43000,
              "WETS": 260, "B02": 47000, "B12": 3000}
    vocab = tr.build_vocabulary(counts, sum(counts.values()), min_share=0.0005, min_count=20)
    assert set(vocab.values()) == {"Analog", "Text", "Discrete", "PM", "PDM", "EAST", "WEST", "B02", "B12"}
    snapped, _ = tr.snap_to_vocabulary(pd.Series(["Aalog", "Tetx", "EAT", "WETS", "B22", "0B2", "pdm"]),
                                       vocab, {})
    assert snapped.iloc[:4].tolist() == ["Analog", "Text", "EAST", "WEST"]
    assert pd.isna(snapped.iloc[4])                      # substitution on a short value: ambiguous -> missing
    assert snapped.iloc[5] == "B02" and snapped.iloc[6] == "PDM"