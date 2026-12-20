"""
Transformation step of the predictive-maintenance pipeline.

Reads what validation accepted and writes clean, typed, analysis-ready data:
    data_lake/transformed/<mode>/<dataset>/...      cleaned rows (snake_case columns)
    data_lake/quarantine/transform/<dataset>/...    rows that cannot be repaired
    data_lake/transformation_reports/...            JSON report: repairs, vocabularies, unknown values

What it does
    all datasets          typing, snake_case column names, derived features
    operating_conditions  power, temperature difference, wear x torque, label-consistency flag
    equipment_metadata    text folding, category snapping, Equipment_ID / Tag_name canonical form,
                          one row per tag (duplicates merged, missing fields filled from the copies)
    maintenance_history   same cleaning + WorkOrder repair, dates normalised to ISO,
                          work hours repaired, durations and an is_corrective flag

Text folding (every free-text / categorical column)
    Unicode NFKC, Greek/Cyrillic lookalike letters -> Latin, zero-width characters removed,
    spaces collapsed, placeholders (n/a, -, null, ...) -> missing.

Category snapping (data-driven, no hand-written lists)
    Pass 1 counts every value of a categorical column over the whole dataset. A value that
    makes up at least VOCAB_MIN_SHARE of the rows (and VOCAB_MIN_COUNT rows) is a "real"
    category. In pass 2 every rarer value is matched to the closest real category
    (case-insensitive; one character deleted / inserted / two neighbours swapped) or set to
    missing if no single category fits. A frequent typo is dropped from the vocabulary when a
    category TYPO_RATIO times more frequent is one such edit away.
    The report lists the vocabularies and the most common values that were set to missing,
    so you can check that the snapping did what you expect.

Entry points (no required arguments, raise TransformationError on failure):
    transform_batch()    transform_stream()

CLI (from the project root):
    python -m pipeline.transformation batch [--force]
    python -m pipeline.transformation stream
    python -m pipeline.transformation summary
    python -m pipeline.transformation links     # do maintenance Equipment_IDs exist in the metadata?
"""
import argparse
import json
import logging
import math
import re
from collections import Counter
from pathlib import Path

import numpy as np
import pandas as pd

from pipeline import ingestion as ing
from pipeline import validation as val

logger = logging.getLogger(__name__)

CHUNK_SIZE = 100_000
DEFAULT_MAX_REJECT_RATE = 0.2      # safety net, on top of what validation already rejected

# --- category snapping -------------------------------------------------------
VOCAB_MIN_SHARE = 0.0005           # a real category covers >= 0.05% of the non-missing rows
VOCAB_MIN_COUNT = 20               # ... and at least this many rows
TYPO_RATIO = 20                    # a category this many times rarer than a near neighbour is its typo

# --- repair limits -----------------------------------------------------------
WORK_ORDER_RANGE = (10_000_000, 99_999_999)   # 8-digit work orders; anything else -> missing
WORK_MAX_HOURS = 500.0                        # ActualWork / PlannedWork above this -> missing

BATCH_DATASETS = ["operating_conditions", "equipment_anomaly", "sensor_measurements",
                  "equipment_metadata", "maintenance_history"]


class TransformationError(Exception):
    """Raised when transformation cannot complete or too many rows are lost."""


# =============================================================================
# TEXT HELPERS
# =============================================================================

# Greek and Cyrillic letters that look like Latin ones (the corruption seen in the data).
HOMOGLYPHS = str.maketrans({
    # Greek capitals
    "Α": "A", "Β": "B", "Ε": "E", "Ζ": "Z", "Η": "H", "Ι": "I", "Κ": "K", "Μ": "M",
    "Ν": "N", "Ο": "O", "Ρ": "P", "Τ": "T", "Υ": "Y", "Χ": "X",
    # Greek lowercase
    "ο": "o", "ν": "v", "ι": "i", "κ": "k", "ρ": "p", "τ": "t", "υ": "u", "χ": "x", "α": "a",
    # Cyrillic capitals
    "А": "A", "В": "B", "Е": "E", "К": "K", "М": "M", "Н": "H", "О": "O", "Р": "P",
    "С": "C", "Т": "T", "Х": "X", "У": "Y", "І": "I", "Ј": "J", "Ѕ": "S",
    # Cyrillic lowercase
    "а": "a", "е": "e", "о": "o", "р": "p", "с": "c", "х": "x", "у": "y", "і": "i",
    "ј": "j", "ѕ": "s", "ԁ": "d", "ӏ": "l",
})
_INVISIBLE = "[\u200b-\u200f\u2060\ufeff\u00ad]"


def _via_unique(series, func):
    """Apply func (Series -> Series) to the unique values only, then map back (fast on repeats)."""
    uniques = series.dropna().unique()
    if len(uniques) == 0:
        return series
    mapped = func(pd.Series(uniques))
    return series.map(dict(zip(uniques, mapped.tolist())))


def fold_text(series):
    """NFKC + lookalike letters -> Latin + invisible characters removed + spaces collapsed."""
    def _fold(u):
        u = u.str.normalize("NFKC").str.translate(HOMOGLYPHS)
        u = u.str.replace(_INVISIBLE, "", regex=True).str.replace(r"\s+", " ", regex=True)
        return u.str.strip()
    return _via_unique(series.astype(str), _fold)


def clean_text(series, keep=()):
    """fold_text, then placeholders (n/a, -, null, ...) become missing."""
    folded = fold_text(series)
    return folded.mask(val._null_mask(folded, keep))


def _number(series):
    stripped = series.astype(str).str.strip()
    return pd.to_numeric(stripped.mask(val._null_mask(stripped)), errors="coerce")


# --- canonical forms for structured columns -----------------------------------

def canon_building(s):
    """'b2', 'Building 4', 'BLDG-04' -> 'B02', 'B04', 'B04'. Other values are left alone."""
    m = s.str.extract(r"^(?:b|bldg|building)[\s_.#-]*0*(\d{1,2})$", flags=re.I)[0]
    return ("B" + m.str.zfill(2)).where(m.notna(), s)


def canon_line(s):
    """'line 4', 'Line-b' -> 'LINE_4', 'LINE_B'."""
    m = s.str.extract(r"^line[\s_.-]*([A-Za-z0-9]+)$", flags=re.I)[0]
    return ("LINE_" + m.str.upper()).where(m.notna(), s)


# letters, digits, optional letter suffix, optional "_NN" sensor index (metadata: P-101_55)
_ID_STANDARD = r"^([A-Z]{1,5})[\s_.\-]*(\d{1,6})([A-Z]{0,2})(?:[\s_.\-]+(\d{1,3}))?$"
_ID_PLAUSIBLE = r"^(?=.*\d)[A-Z0-9][A-Z0-9 _./\-]{0,24}$"


def _strip_id(s):
    """Upper case and drop stray leading signs ('-P102_90' -> 'P102_90')."""
    return s.str.upper().str.replace(r"^[^A-Z0-9]+", "", regex=True)


def canon_equipment_id(s):
    """'p101', 'P_101', 'hx-2201a', '-P102_90' -> 'P-101', 'P-101', 'HX-2201A', 'P-102'.

    The "_NN" part of a metadata ID is a sensor number, not part of the machine: it is dropped
    here and kept separately by equipment_sensor_index. An ID with an unusual shape ('P/101')
    is kept as it is (upper case) as long as it looks like an ID (letters, digits and - _ / .
    only, at least one digit). Anything else -> missing.
    """
    up = _strip_id(s)
    m = up.str.extract(_ID_STANDARD)
    standard = m[0] + "-" + m[1] + m[2]
    return standard.where(m[0].notna(), up.where(up.str.match(_ID_PLAUSIBLE)))


def equipment_sensor_index(s):
    """'P-101_55' -> 55 (missing when the ID has no sensor number)."""
    return pd.to_numeric(_strip_id(s).str.extract(_ID_STANDARD)[3], errors="coerce").astype("Int64")


def clean_equipment_id(series, repairs):
    """Fold, null placeholders, canonical form; counts what could not be put in standard form."""
    folded = clean_text(series)
    out = _via_unique(folded, canon_equipment_id)
    repairs["Equipment_ID:unparseable"] += int((folded.notna() & out.isna()).sum())
    repairs["Equipment_ID:nonstandard_shape_kept"] += int(
        (out.notna() & ~_strip_id(folded).str.match(_ID_STANDARD, na=False)).sum())
    return out


def canon_tag(s):
    """Tag names are lowercase snake_case."""
    return s.str.lower().str.replace(r"[\s\-]+", "_", regex=True).str.strip("_")


CATEGORICAL = {
    "equipment_metadata": {
        "Server_name": {}, "Units": {"keep": ["-"]},          # "-" = dimensionless, a real unit
        "Building": {"canon": canon_building}, "Production_line": {"canon": canon_line},
        "Equipment_type": {}, "Variable_type": {},
    },
    "maintenance_history": {
        "Location (building number)": {"canon": canon_building}, "Region": {}, "OrderType": {},
        "MaintenanceWorkCenter": {}, "OperationWorkCenter": {},
        "Maintenance_activity_type": {}, "OrderStatus": {},
    },
}

RENAMES = {
    "equipment_metadata": {
        "Tag_name": "tag_name", "Server_name": "server_name", "Description": "description",
        "Units": "units", "Building": "building", "Production_line": "production_line",
        "Equipment_ID": "equipment_id", "Equipment_type": "equipment_type",
        "Variable_type": "variable_type",
    },
    "maintenance_history": {
        "Location (building number)": "building", "Region": "region", "WorkOrder": "work_order",
        "Equipment_ID": "equipment_id", "OrderType": "order_type",
        "WorkOrderDescription": "work_order_description",
        "OperationDescription": "operation_description",
        "MaintenanceWorkCenter": "maintenance_work_center",
        "OperationWorkCenter": "operation_work_center",
        "Maintenance_activity_type": "maintenance_activity_type",
        "CreatedDate": "created_date", "ScheduledStartDate": "scheduled_start_date",
        "ScheduledFinishDate": "scheduled_finish_date", "ActualStartDate": "actual_start_date",
        "ActualFinishDate": "actual_finish_date",
        "TechnicalCompletionDate": "technical_completion_date", "CloseData": "close_date",
        "ActualWork": "actual_work_hours", "PlannedWork": "planned_work_hours",
        "OrderStatus": "order_status",
    },
}

DATE_COLUMNS = ["CreatedDate", "ScheduledStartDate", "ScheduledFinishDate", "ActualStartDate",
                "ActualFinishDate", "TechnicalCompletionDate", "CloseData"]
FREE_TEXT = {"equipment_metadata": ["Description"],
             "maintenance_history": ["WorkOrderDescription", "OperationDescription"]}


# =============================================================================
# CATEGORY SNAPPING
# =============================================================================

def _prepare_categorical(series, spec):
    """Fold, null the placeholders and apply the column's canonical form."""
    s = clean_text(series, spec.get("keep", ()))
    if "canon" in spec:
        s = _via_unique(s, spec["canon"])
    return s


def build_vocabulary(counts, total, min_share=None, min_count=None):
    """counts: Counter of cleaned values. Returns {casefolded key: display form}."""
    min_share = VOCAB_MIN_SHARE if min_share is None else min_share
    min_count = VOCAB_MIN_COUNT if min_count is None else min_count
    by_key = {}
    for form, n in counts.items():
        entry = by_key.setdefault(form.casefold(), {"total": 0, "form": form, "best": 0})
        entry["total"] += n
        if n > entry["best"]:
            entry["form"], entry["best"] = form, n
    threshold = max(min_count, math.ceil(min_share * total))
    totals = {k: e["total"] for k, e in by_key.items()}
    vocab = {k: e["form"] for k, e in by_key.items() if e["total"] >= threshold}
    if not vocab:                       # tiny dataset: nothing is "frequent", so snap nothing
        return {k: e["form"] for k, e in by_key.items()}
    # A frequent typo ('Aalog', 'EAT', 'WETS') passes the threshold too. Drop a value that is
    # one deletion / insertion / swap away from a category TYPO_RATIO times more frequent.
    for k in sorted(vocab, key=totals.get):
        if any(v != k and totals[v] >= TYPO_RATIO * totals[k] and _typo_of(k, v) for v in vocab):
            del vocab[k]
    return vocab


def _typo_of(k, v, allow_substitution=False):
    """True if k is v with one character deleted / inserted / two neighbours swapped
    (or, for long values only, one character replaced). Values under 3 characters never match."""
    if len(k) < 3 or len(v) < 3:
        return False
    if len(k) == len(v):
        diff = [i for i in range(len(k)) if k[i] != v[i]]
        if len(diff) == 2 and diff[1] == diff[0] + 1 and k[diff[0]] == v[diff[1]] \
                and k[diff[1]] == v[diff[0]]:
            return True
        return allow_substitution and len(k) >= 8 and len(diff) == 1
    if abs(len(k) - len(v)) != 1:
        return False
    short, long_ = (k, v) if len(k) < len(v) else (v, k)
    return any(long_[:i] + long_[i + 1:] == short for i in range(len(long_)))


def snap_to_vocabulary(series, vocab, cache):
    """Map each value to its category (the one it is a typo of); None if no single category fits."""
    key = series.str.casefold()
    keys = list(vocab)
    mapping = {}
    for k in key.dropna().unique():
        if k in vocab:
            mapping[k] = vocab[k]
        else:
            if k not in cache:
                hits = [v for v in keys if _typo_of(k, v, allow_substitution=True)]
                cache[k] = vocab[hits[0]] if len(hits) == 1 else None   # ambiguous -> missing
            mapping[k] = cache[k]
    return key.map(mapping), key


def _learn_vocabularies(source, name):
    """Pass 1: count the cleaned values of every categorical column over the whole file."""
    specs = CATEGORICAL[name]
    counts = {c: Counter() for c in specs}
    rows = 0
    for chunk in pd.read_csv(source, dtype=str, keep_default_na=False,
                             usecols=list(specs), chunksize=CHUNK_SIZE):
        rows += len(chunk)
        for column, spec in specs.items():
            counts[column].update(_prepare_categorical(chunk[column], spec).dropna().value_counts().to_dict())
    return {c: build_vocabulary(counts[c], sum(counts[c].values())) for c in specs}, rows


def _apply_categoricals(df, name, vocabs, caches, repairs, unknowns):
    out = {}
    for column, spec in CATEGORICAL[name].items():
        prepared = _prepare_categorical(df[column], spec)
        snapped, key = snap_to_vocabulary(prepared, vocabs[column], caches[column])
        in_vocab = key.isin(list(vocabs[column]))
        repairs[f"{column}:snapped_to_category"] += int((snapped.notna() & ~in_vocab).sum())
        lost = prepared.notna() & snapped.isna()
        repairs[f"{column}:unknown_set_to_missing"] += int(lost.sum())
        unknowns[column].update(prepared[lost].value_counts().to_dict())
        out[column] = snapped
    return out


# =============================================================================
# SMALL DATASETS (AI4I, equipment anomaly, SKAB): typing + derived features
# =============================================================================

def _meta_columns(df):
    return [c for c in df.columns if c.startswith("_") and c != "_source_file"]


def clean_operating_conditions(df):
    out = pd.DataFrame(index=df.index)
    out["udi"] = _number(df["UDI"]).astype("Int64")
    out["product_id"] = df["Product ID"].str.strip()
    out["type"] = df["Type"].str.strip().str.upper()
    out["air_temp_k"] = _number(df["Air temperature [K]"])
    out["process_temp_k"] = _number(df["Process temperature [K]"])
    out["rotational_speed_rpm"] = _number(df["Rotational speed [rpm]"])
    out["torque_nm"] = _number(df["Torque [Nm]"])
    out["tool_wear_min"] = _number(df["Tool wear [min]"])
    flags = ["machine_failure", "twf", "hdf", "pwf", "osf", "rnf"]
    for flag, source in zip(flags, ["Machine failure", "TWF", "HDF", "PWF", "OSF", "RNF"]):
        out[flag] = _number(df[source]).astype("Int64")
    # derived physics features (the AI4I failure modes depend on these quantities)
    out["temp_diff_k"] = out["process_temp_k"] - out["air_temp_k"]
    out["power_w"] = out["torque_nm"] * out["rotational_speed_rpm"] * 2 * math.pi / 60
    out["wear_torque"] = out["tool_wear_min"] * out["torque_nm"]
    modes = ["twf", "hdf", "pwf", "osf", "rnf"]
    out["failure_mode_count"] = out[modes].sum(axis=1).astype("Int64")
    # the source label is left untouched; the ML step decides what to do with these rows
    out["label_inconsistent"] = (out["machine_failure"] != (out["failure_mode_count"] > 0).astype("Int64")).astype("Int64")
    repairs = Counter({"label_inconsistent": int(out["label_inconsistent"].sum())})
    return pd.concat([df[_meta_columns(df)], out], axis=1), repairs


def clean_equipment_anomaly(df):
    out = pd.DataFrame(index=df.index)
    for column in ["temperature", "pressure", "vibration", "humidity"]:
        out[column] = _number(df[column])
    out["equipment"] = df["equipment"].str.strip()
    out["location"] = df["location"].str.strip()
    out["faulty"] = _number(df["faulty"]).astype("Int64")
    return pd.concat([df[_meta_columns(df)], out], axis=1), Counter()


SENSOR_RENAMES = {"Accelerometer1RMS": "accelerometer1_rms", "Accelerometer2RMS": "accelerometer2_rms",
                  "Current": "current", "Pressure": "pressure", "Temperature": "temperature",
                  "Thermocouple": "thermocouple", "Voltage": "voltage",
                  "Volume Flow RateRMS": "volume_flow_rate_rms"}


def clean_sensor_measurements(df):
    out = pd.DataFrame(index=df.index)
    out["datetime"] = pd.to_datetime(df["datetime"].str.strip(), format=val.DATETIME_FORMAT, errors="coerce")
    for source, target in SENSOR_RENAMES.items():
        out[target] = _number(df[source])
    out = pd.concat([df[_meta_columns(df)], out], axis=1).sort_values("datetime", kind="stable")
    return out.reset_index(drop=True), Counter()


SMALL_CLEANERS = {
    "operating_conditions": clean_operating_conditions,
    "equipment_anomaly": clean_equipment_anomaly,
    "sensor_measurements": clean_sensor_measurements,
}


# =============================================================================
# BIG DATASETS: equipment metadata and maintenance history
# =============================================================================

def _drop_exact_duplicates(df, seen_hashes):
    columns = [c for c in df.columns if not c.startswith("_")]
    hashes = pd.util.hash_pandas_object(df[columns], index=False)
    duplicate = hashes.duplicated() | hashes.isin(seen_hashes)
    seen_hashes.update(hashes.tolist())
    return df[~duplicate], int(duplicate.sum())


def clean_metadata_chunk(df, vocabs, caches, repairs, unknowns):
    out = pd.DataFrame(index=df.index)
    out["Tag_name"] = _via_unique(clean_text(df["Tag_name"]), canon_tag)
    out["Equipment_ID"] = clean_equipment_id(df["Equipment_ID"], repairs)
    out["sensor_index"] = equipment_sensor_index(clean_text(df["Equipment_ID"]))
    out["Description"] = clean_text(df["Description"])
    for column, values in _apply_categoricals(df, "equipment_metadata", vocabs, caches, repairs, unknowns).items():
        out[column] = values
    out = out.rename(columns=RENAMES["equipment_metadata"])
    return pd.concat([df[_meta_columns(df)], out], axis=1)


def clean_maintenance_chunk(df, vocabs, caches, repairs, unknowns):
    out = pd.DataFrame(index=df.index)

    out["Equipment_ID"] = clean_equipment_id(df["Equipment_ID"], repairs)

    # WorkOrder: '-20000027.0' -> 20000027; zero, 10-digit outliers and junk -> missing
    raw_order = clean_text(df["WorkOrder"])
    repaired = pd.to_numeric(raw_order, errors="coerce").abs().round()
    in_range = repaired.between(*WORK_ORDER_RANGE)
    out["WorkOrder"] = repaired.where(in_range).astype("Int64")
    repairs["WorkOrder:repaired"] += int((in_range & ~raw_order.str.match(r"^\d{8}$", na=False)).sum())
    repairs["WorkOrder:set_to_missing"] += int((raw_order.notna() & ~in_range).sum())

    for column, values in _apply_categoricals(df, "maintenance_history", vocabs, caches, repairs, unknowns).items():
        out[column] = values
    for column in FREE_TEXT["maintenance_history"]:
        out[column] = clean_text(df[column])

    for column in DATE_COLUMNS:
        text = clean_text(df[column])
        parsed = val.parse_dates(text)
        repairs[f"{column}:unparseable_set_to_missing"] += int((text.notna() & parsed.isna()).sum())
        repairs[f"{column}:format_normalised"] += int(
            (parsed.notna() & ~text.str.match(r"^\d{4}-\d{2}-\d{2}$", na=False)).sum())
        out[column] = parsed

    for column, flag in [("ActualWork", "actual"), ("PlannedWork", "planned")]:
        hours = _number(df[column])
        repairs[f"{column}:sign_repaired"] += int((hours < 0).sum())
        hours = hours.abs()
        too_big = hours > WORK_MAX_HOURS
        repairs[f"{column}:above_limit_set_to_missing"] += int(too_big.sum())
        out[column] = hours.mask(too_big)

    out = out.rename(columns=RENAMES["maintenance_history"])

    # derived features; negative durations (finish before start) are not trusted
    conflict = (out["actual_finish_date"] < out["actual_start_date"]) | \
               (out["scheduled_finish_date"] < out["scheduled_start_date"])
    out["date_conflict"] = conflict.astype("int8")
    repair_days = (out["actual_finish_date"] - out["actual_start_date"]).dt.days
    out["repair_days"] = repair_days.where(repair_days >= 0).astype("Int64")
    out["start_delay_days"] = (out["actual_start_date"] - out["scheduled_start_date"]).dt.days.astype("Int64")
    out["is_corrective"] = (out["order_type"] == "CM").astype("int8")
    return pd.concat([df[_meta_columns(df)], out], axis=1)


def _split_rejects(df, rules):
    """rules: [(reason, mask of rows to reject)]. Returns (kept, rejected with _reject_reason)."""
    reject = pd.Series(False, index=df.index)
    reason = pd.Series("", index=df.index)
    for label, mask in rules:
        new = mask & ~reject
        reason = reason.mask(new, label)
        reject |= mask
    return df[~reject], df[reject].assign(_reject_reason=reason[reject])


def _merge_metadata_duplicates(df):
    """One row per tag: take the most complete copy and fill its gaps from the other copies."""
    data = [c for c in df.columns if not c.startswith("_")]
    df = df.assign(_filled=df[data].notna().sum(axis=1))
    df = df.sort_values("_filled", ascending=False, kind="stable").drop(columns="_filled")
    counts = df.groupby("tag_name", sort=False).size().rename("source_rows")
    merged = df.groupby("tag_name", sort=False).first()    # first non-missing value per column
    return merged.join(counts).reset_index()


# =============================================================================
# PATHS AND STATE
# =============================================================================

def transformed_dir(mode, name):
    return ing.LAKE_DIR / "transformed" / mode / name


def quarantine_dir(name):
    return ing.LAKE_DIR / "quarantine" / "transform" / name


def report_dir():
    return ing.LAKE_DIR / "transformation_reports"


def state_path():
    return ing.state_dir() / "transformation_state.json"


def _latest_validated(name):
    files = sorted(val.validated_dir("batch", name).glob("*.csv"))
    if not files:
        return None
    path = files[-1]
    # validation --force rewrites the same batch id, so the file's mtime is part of the signature
    return {"batch_id": path.stem, "path": path, "signature": f"{path.stem}:{path.stat().st_mtime_ns}"}


def _write_csv(df, path, date_format="%Y-%m-%d"):
    tmp = path.with_suffix(".tmp")
    df.to_csv(tmp, index=False, date_format=date_format)
    tmp.replace(path)


# =============================================================================
# BATCH TRANSFORMATION
# =============================================================================

def _transform_small(name, entry, transformed_at):
    df = pd.read_csv(entry["path"], dtype=str, keep_default_na=False)
    clean, repairs = SMALL_CLEANERS[name](df)
    out_path = transformed_dir("batch", name) / f"{entry['batch_id']}.csv"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fmt = "%Y-%m-%d %H:%M:%S" if name == "sensor_measurements" else "%Y-%m-%d"
    _write_csv(clean.assign(_transformed_at=transformed_at), out_path, fmt)
    return {"rows_in": len(df), "rows_out": len(clean), "rejected": 0, "duplicates_dropped": 0,
            "repairs": dict(repairs)}


# raw column behind each reject reason, so the report can show what the bad values looked like
REJECT_SOURCE = {
    "tag_name:missing": "Tag_name",
    "equipment_id:missing_or_unparseable": "Equipment_ID",
    "order_type:unknown": "OrderType",
    "created_date:invalid": "CreatedDate",
}


def _transform_big(name, entry, transformed_at):
    source = entry["path"]
    vocabs, rows_in = _learn_vocabularies(source, name)
    caches = {c: {} for c in vocabs}
    repairs, unknowns = Counter(), {c: Counter() for c in vocabs}
    cleaner = clean_metadata_chunk if name == "equipment_metadata" else clean_maintenance_chunk

    seen, kept_chunks = set(), []
    n_duplicates = n_rejected = 0
    reject_reasons, reject_examples = Counter(), {}
    reject_path = quarantine_dir(name) / f"{entry['batch_id']}.csv"
    reject_path.parent.mkdir(parents=True, exist_ok=True)
    reject_path.unlink(missing_ok=True)
    wrote_rejects = False
    out_path = transformed_dir("batch", name) / f"{entry['batch_id']}.csv"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_out = out_path.with_suffix(".tmp")
    first = True

    for chunk in pd.read_csv(source, dtype=str, keep_default_na=False, chunksize=CHUNK_SIZE):
        clean = cleaner(chunk, vocabs, caches, repairs, unknowns)
        if name == "equipment_metadata":
            rules = [("tag_name:missing", clean["tag_name"].isna()),
                     ("equipment_id:missing_or_unparseable", clean["equipment_id"].isna())]
        else:
            rules = [("equipment_id:missing_or_unparseable", clean["equipment_id"].isna()),
                     ("order_type:unknown", clean["order_type"].isna()),
                     ("created_date:invalid", clean["created_date"].isna())]
        kept, rejected = _split_rejects(clean, rules)
        reject_reasons.update(rejected["_reject_reason"].value_counts().to_dict())
        n_rejected += len(rejected)
        if len(rejected):
            for reason, raw_column in REJECT_SOURCE.items():     # keep the ORIGINAL values
                if raw_column in chunk.columns:
                    rejected[f"raw_{raw_column}"] = chunk.loc[rejected.index, raw_column]
                    hit = rejected["_reject_reason"] == reason
                    if hit.any():
                        reject_examples.setdefault(reason, Counter()).update(
                            rejected.loc[hit, f"raw_{raw_column}"].value_counts().head(1000).to_dict())
            rejected.to_csv(reject_path, mode="a", header=not wrote_rejects, index=False)
            wrote_rejects = True

        kept, dropped = _drop_exact_duplicates(kept, seen)    # variants that now collapse
        n_duplicates += dropped
        if name == "equipment_metadata":
            kept_chunks.append(kept)                          # merged per tag at the end
        else:
            kept.assign(_transformed_at=transformed_at).to_csv(
                tmp_out, mode="w" if first else "a", header=first, index=False, date_format="%Y-%m-%d")
            first = False

    rate = n_rejected / rows_in if rows_in else 0.0
    too_many_rejects = rate > DEFAULT_MAX_REJECT_RATE
    rows_out, distinct = 0, {}

    if too_many_rejects:
        tmp_out.unlink(missing_ok=True)                       # no half-trusted output
    elif name == "equipment_metadata":
        merged = _merge_metadata_duplicates(pd.concat(kept_chunks, ignore_index=True))
        rows_out = len(merged)
        distinct = {"tag_name": int(merged["tag_name"].nunique()),
                    "equipment_id": int(merged["equipment_id"].nunique())}
        merged.assign(_transformed_at=transformed_at).to_csv(tmp_out, index=False)
        tmp_out.replace(out_path)
    else:
        ids, n = set(), 0
        for part in pd.read_csv(tmp_out, usecols=["equipment_id"], dtype=str, chunksize=CHUNK_SIZE):
            ids.update(part["equipment_id"].unique())
            n += len(part)
        rows_out, distinct = n, {"equipment_id": len(ids)}
        tmp_out.replace(out_path)
    if not wrote_rejects:
        reject_path.unlink(missing_ok=True)

    return {"rows_in": rows_in, "rows_out": rows_out, "rejected": n_rejected,
            "reject_rate": round(rate, 4), "reject_reasons": dict(reject_reasons),
            "top_rejected_values": {r: dict(c.most_common(20)) for r, c in reject_examples.items()},
            "duplicates_dropped": n_duplicates, "distinct_after": distinct,
            "repairs": dict(repairs), "too_many_rejects": too_many_rejects,
            "vocabularies": {c: sorted(v.values()) for c, v in vocabs.items()},
            "top_unknown_values": {c: dict(u.most_common(15)) for c, u in unknowns.items() if u}}


def transform_dataset_batch(name, force=False):
    entry = _latest_validated(name)
    if entry is None:
        raise TransformationError(f"{name}: no validated batch found (run validation first)")
    state = ing._load_json(state_path())
    if not force and state.get("batch", {}).get(name) == entry["signature"]:
        logger.info("[transform-batch] %s already transformed -> skipped", name)
        return {"dataset": name, "status": "SKIPPED"}

    transformed_at = ing._utc_now().isoformat()
    worker = _transform_small if name in SMALL_CLEANERS else _transform_big
    result = worker(name, entry, transformed_at)

    failed = result.get("too_many_rejects", False)
    report = {"dataset": name, "mode": "batch", "batch_id": entry["batch_id"],
              "transformed_at": transformed_at,
              "status": "FAILED_THRESHOLD" if failed else "OK", **result}
    ing._write_json(report_dir() / f"{name}_{entry['batch_id']}.json", report)   # before failing
    logger.info("[transform-batch] %s: %d rows in, %d out, %d rejected, %d duplicates merged/dropped",
                name, result["rows_in"], result["rows_out"], result["rejected"],
                result["duplicates_dropped"])
    if failed:
        raise TransformationError(
            f"{name}: {result['reject_rate']:.1%} of the validated rows could not be repaired "
            f"(limit {DEFAULT_MAX_REJECT_RATE:.0%}). Run: python -m pipeline.transformation summary "
            f"--datasets {name}")

    state = ing._load_json(state_path())
    state.setdefault("batch", {})[name] = entry["signature"]
    ing._write_json(state_path(), state)
    return {"dataset": name, "status": "TRANSFORMED", "rows_in": result["rows_in"],
            "rows_out": result["rows_out"], "rejected": result["rejected"]}


def transform_batch(datasets=None, force=False):
    """Transform the latest validated batch of every dataset."""
    results, failures = [], []
    for name in datasets or BATCH_DATASETS:
        try:
            results.append(transform_dataset_batch(name, force=force))
        except Exception as error:
            logger.exception("[transform-batch] %s failed", name)
            failures.append(f"{name}: {error}")
    if failures:
        raise TransformationError("Batch transformation failed -> " + " | ".join(failures))
    return results


# =============================================================================
# STREAM TRANSFORMATION
# =============================================================================
# Processes the validated JSONL micro-batches that were not transformed yet
# (watermark = last file name). Same cleaners as batch, no cross-file state.

def _read_jsonl(path):
    with open(path, encoding="utf-8") as f:
        records = [json.loads(line) for line in f if line.strip()]
    return pd.DataFrame(records).astype(str)


def transform_dataset_stream(name):
    files = sorted(val.validated_dir("stream", name).glob("*.jsonl"))
    state = ing._load_json(state_path())
    watermark = state.get("stream", {}).get(name)
    new_files = [f for f in files if watermark is None or f.name > watermark]
    if not new_files:
        return {"dataset": name, "status": "NOTHING_NEW", "files": 0}

    out_dir = transformed_dir("stream", name)
    out_dir.mkdir(parents=True, exist_ok=True)
    transformed_at = ing._utc_now().isoformat()
    events, repairs = 0, Counter()

    for path in new_files:
        df = _read_jsonl(path)
        if df.empty:
            continue
        clean, counts = SMALL_CLEANERS[name](df)
        repairs.update(counts)
        events += len(clean)
        tmp = (out_dir / path.name).with_suffix(".tmp")
        clean.assign(_transformed_at=transformed_at).to_json(
            tmp, orient="records", lines=True, force_ascii=False, date_format="iso")
        tmp.replace(out_dir / path.name)

        state = ing._load_json(state_path())
        state.setdefault("stream", {})[name] = path.name
        ing._write_json(state_path(), state)

    ing._write_json(report_dir() / f"{name}_stream_{ing._utc_now().strftime('%Y%m%dT%H%M%S%fZ')}.json",
                    {"dataset": name, "mode": "stream", "files": len(new_files), "events": events,
                     "repairs": dict(repairs), "transformed_at": transformed_at, "status": "OK"})
    logger.info("[transform-stream] %s: %d file(s), %d events", name, len(new_files), events)
    return {"dataset": name, "status": "TRANSFORMED", "files": len(new_files), "events": events}


def transform_stream(datasets=None):
    results, failures = [], []
    for name in datasets or ing.STREAM_DATASETS:
        try:
            results.append(transform_dataset_stream(name))
        except Exception as error:
            logger.exception("[transform-stream] %s failed", name)
            failures.append(f"{name}: {error}")
    if failures:
        raise TransformationError("Stream transformation failed -> " + " | ".join(failures))
    return results


# =============================================================================
# SUMMARY AND LINK CHECK
# =============================================================================

def show_summary(datasets=None):
    for name in datasets or BATCH_DATASETS:
        reports = sorted(f for f in report_dir().glob(f"{name}_*.json") if "_stream_" not in f.name)
        if not reports:
            print(f"\n{name}: not transformed yet")
            continue
        r = json.loads(reports[-1].read_text(encoding="utf-8"))
        print("\n" + "=" * 78)
        print(f"{name}: in={r['rows_in']} out={r['rows_out']} rejected={r['rejected']} "
              f"duplicates_dropped={r['duplicates_dropped']}")
        if r.get("distinct_after"):
            print(f"  distinct after cleaning: {r['distinct_after']}")
        if r.get("reject_reasons"):
            print("  REJECTED because of:")
            for reason, n in sorted(r["reject_reasons"].items(), key=lambda kv: -kv[1]):
                print(f"    {n:>10}  {reason}")
        for reason, values in r.get("top_rejected_values", {}).items():
            print(f"  most common raw values behind {reason}: {values}")
        repairs = {k: v for k, v in r["repairs"].items() if v}
        if repairs:
            print("  REPAIRS (rows changed):")
            for reason, n in sorted(repairs.items(), key=lambda kv: -kv[1]):
                print(f"    {n:>10}  {reason}")
        for column, values in r.get("vocabularies", {}).items():
            shown = values if len(values) <= 25 else values[:25] + [f"... (+{len(values) - 25})"]
            print(f"  categories {column}: {shown}")
        for column, values in r.get("top_unknown_values", {}).items():
            print(f"  set to missing in {column}: {values}")


def link_report():
    """Do the Equipment_IDs of the maintenance history exist in the sensor metadata?"""
    ids = {}
    for name in ["equipment_metadata", "maintenance_history"]:
        files = sorted(transformed_dir("batch", name).glob("*.csv"))
        if not files:
            print(f"{name}: not transformed yet")
            return None
        ids[name] = pd.read_csv(files[-1], usecols=["equipment_id"], dtype=str)["equipment_id"].dropna()
    meta, maint = set(ids["equipment_metadata"]), ids["maintenance_history"]
    known = maint.isin(meta)
    result = {"metadata_equipment": len(meta), "maintenance_equipment": int(maint.nunique()),
              "maintenance_equipment_in_metadata": int(maint[known].nunique()),
              "maintenance_rows": len(maint), "maintenance_rows_with_known_equipment": int(known.sum()),
              "share_of_rows_linked": round(float(known.mean()), 4)}
    print(json.dumps(result, indent=2))
    return result


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Transformation step")
    sub = parser.add_subparsers(dest="mode", required=True)
    b = sub.add_parser("batch", help="transform the latest validated batches")
    b.add_argument("--datasets", nargs="*", default=None)
    b.add_argument("--force", action="store_true")
    s = sub.add_parser("stream", help="transform new validated stream micro-batches")
    s.add_argument("--datasets", nargs="*", default=None)
    r = sub.add_parser("summary", help="print the latest transformation report per dataset")
    r.add_argument("--datasets", nargs="*", default=None)
    sub.add_parser("links", help="check maintenance Equipment_IDs against the sensor metadata")

    args = parser.parse_args()
    if args.mode == "batch":
        for result in transform_batch(args.datasets, force=args.force):
            print(result)
    elif args.mode == "stream":
        for result in transform_stream(args.datasets):
            print(result)
    elif args.mode == "summary":
        show_summary(args.datasets)
    else:
        link_report()


if __name__ == "__main__":
    main()