"""
Validation step (data contract) of the predictive-maintenance pipeline.

Reads what ingestion wrote to the raw zone and splits it into:
    data_lake/validated/<mode>/<dataset>/...   rows that satisfy the contract
    data_lake/quarantine/<mode>/<dataset>/...  rejected rows + _reject_reason
    data_lake/validation_reports/...           JSON report with counts per rule

Rule severities
    error : the row is quarantined (missing required value, wrong type,
            impossible value, bad pattern/allowed value, duplicate key, ...)
    warn  : the row is kept but counted in the report (unusual but possible)

Entry points (no required arguments, raise ValidationError on failure):
    validate_batch()    validate_stream()

CLI (from the project root):
    python -m pipeline.validation profile     # look at the data before tuning the contract
    python -m pipeline.validation summary     # which rules rejected / warned how many rows
    python -m pipeline.validation batch [--force]
    python -m pipeline.validation stream
"""
import argparse
import json
import logging
from collections import Counter
from pathlib import Path

import pandas as pd

from pipeline import ingestion as ing

logger = logging.getLogger(__name__)

CHUNK_SIZE = 100_000
DEFAULT_MAX_REJECT_RATE = 0.5   # safety net: more rejects than this => step fails
DATE_FORMAT = "%Y-%m-%d"
# Date shapes accepted for "date" columns. Each shape is matched strictly by a regex
# first, so a corrupted value such as 2019-1-009 or 201-04-20 is NOT guessed at.
# Transformation normalises everything to ISO. Slash dates are read day-first.
DATE_SHAPES = [
    (r"^\d{4}-\d{2}-\d{2}$", "%Y-%m-%d"),
    (r"^\d{4}/\d{2}/\d{2}$", "%Y/%m/%d"),
    (r"^\d{2}/\d{2}/\d{4}$", "%d/%m/%Y"),
    (r"^\d{8}$", "%Y%m%d"),
]
DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"

# Values treated as "missing", compared case-insensitively after stripping spaces
# (includes the -999 sentinel injected by the simulator). A column can opt out of
# a token with keep_tokens=[...] (e.g. "-" is a legitimate value in Units).
NULL_TOKENS = {"", "n/a", "na", "null", "nan", "none", "-", "-999"}


def _null_mask(stripped, keep=()):
    """True where a (already stripped) text value is a missing-value placeholder."""
    tokens = NULL_TOKENS - {k.lower() for k in keep}
    return stripped.str.lower().isin(tokens)


class ValidationError(Exception):
    """Raised when validation cannot complete or the data is too bad."""


# =============================================================================
# DATA CONTRACTS
# =============================================================================
# Column keys:
#   type      str | int | float | binary (0/1) | date | datetime
#   required  False allows empty values (default True)
#   pattern   regex the value must match                        -> error
#   allowed   list of the only legal values                     -> error
#   expected  list of usual values                              -> warn
#   hard_range (lo, hi)  physically impossible outside it       -> error
#   range      (lo, hi)  unusual outside it                     -> warn
#   lenient   True => invalid / pattern / allowed / hard_range violations are
#             warnings instead of errors (use for non-critical columns)
# Dataset keys: unique / warn_unique (lists of key columns), rules (cross-field).

def col(kind, required=True, **rules):
    return {"type": kind, "required": required, **rules}


def lenient(kind, **rules):
    """Optional column: a bad value is a warning (transformation will null or repair it)."""
    return col(kind, required=False, lenient=True, **rules)


def _ge0():
    return (0, None)


CONTRACTS = {
    # ---- AI4I 2020 ---------------------------------------------------------
    "operating_conditions": {
        "columns": {
            "UDI": col("int", hard_range=(1, None)),
            "Product ID": col("str", pattern=r"^[LMH]\d{5}$"),
            "Type": col("str", allowed=["L", "M", "H"]),
            "Air temperature [K]": col("float", hard_range=(0, None), range=(280, 320)),
            "Process temperature [K]": col("float", hard_range=(0, None), range=(290, 330)),
            "Rotational speed [rpm]": col("float", hard_range=(0, None), range=(500, 4000)),
            "Torque [Nm]": col("float", hard_range=(0, None), range=(0, 100)),
            "Tool wear [min]": col("float", hard_range=(0, None), range=(0, 400)),
            "Machine failure": col("binary"),
            "TWF": col("binary"), "HDF": col("binary"), "PWF": col("binary"),
            "OSF": col("binary"), "RNF": col("binary"),
        },
        "unique": [["UDI"], ["Product ID"]],
        "rules": [
            # 'Machine failure' should be 1 whenever one failure mode is 1.
            ("machine_failure_inconsistent", "warn",
             lambda t: t["Machine failure"].fillna(0)
             != t[["TWF", "HDF", "PWF", "OSF", "RNF"]].fillna(0).max(axis=1)),
        ],
    },
    # ---- Industrial Equipment Anomaly -----------------------------------------
    "equipment_anomaly": {
        "columns": {
            "temperature": col("float", range=(-50, 200)),
            "pressure": col("float", range=(0, 200)),
            "vibration": col("float", range=(0, 20)),   # synthetic data: small negatives are noise
            "humidity": col("float", hard_range=(0, 100)),
            "equipment": col("str", expected=["Turbine", "Compressor", "Pump"]),
            "location": col("str", expected=["Atlanta", "Chicago", "San Francisco",
                                              "New York", "Houston"]),
            "faulty": col("binary"),
        },
    },
    # ---- SKAB sensor time series -----------------------------------------------
    "sensor_measurements": {
        "columns": {
            "datetime": col("datetime"),
            "Accelerometer1RMS": col("float", hard_range=_ge0()),
            "Accelerometer2RMS": col("float", hard_range=_ge0()),
            "Current": col("float"),
            "Pressure": col("float"),
            "Temperature": col("float"),
            "Thermocouple": col("float"),
            "Voltage": col("float", hard_range=_ge0()),
            "Volume Flow RateRMS": col("float", hard_range=_ge0()),
        },
        "warn_unique": [["datetime"]],
    },
    # ---- Sensor tags metadata ----------------------------------------------------
    # Strict: Tag_name and Equipment_ID (a sensor must be identifiable).
    "equipment_metadata": {
        "columns": {
            "Tag_name": col("str"),
            "Server_name": lenient("str"),
            "Description": lenient("str"),
            "Units": lenient("str", keep_tokens=["-"]),   # "-" = dimensionless, a real value
            "Building": lenient("str"),
            "Production_line": lenient("str"),
            "Equipment_ID": col("str"),
            "Equipment_type": lenient("str"),
            "Variable_type": lenient("str"),
        },
        "warn_unique": [["Tag_name"]],
    },
    # ---- Maintenance work orders --------------------------------------------------
    # Strict: Equipment_ID, OrderType, CreatedDate (needed to build failure history).
    "maintenance_history": {
        "columns": {
            "Location (building number)": lenient("str"),
            "Region": lenient("str"),
            "WorkOrder": lenient("str", pattern=r"^\d{6,10}$"),
            "Equipment_ID": col("str"),
            "OrderType": col("str"),
            "WorkOrderDescription": lenient("str"),
            "OperationDescription": lenient("str"),
            "MaintenanceWorkCenter": lenient("str"),
            "OperationWorkCenter": lenient("str"),
            "Maintenance_activity_type": lenient("str"),
            "CreatedDate": col("date"),
            "ScheduledStartDate": lenient("date"),
            "ScheduledFinishDate": lenient("date"),
            "ActualStartDate": lenient("date"),
            "ActualFinishDate": lenient("date"),
            "TechnicalCompletionDate": lenient("date"),
            "CloseData": lenient("date"),
            "ActualWork": lenient("float", hard_range=_ge0()),
            "PlannedWork": lenient("float", hard_range=_ge0()),
            "OrderStatus": lenient("str"),
        },
        "rules": [
            ("actual_finish_before_start", "warn",
             lambda t: t["ActualFinishDate"] < t["ActualStartDate"]),
            ("scheduled_finish_before_start", "warn",
             lambda t: t["ScheduledFinishDate"] < t["ScheduledStartDate"]),
        ],
    },
}


# =============================================================================
# RULE ENGINE
# =============================================================================

def parse_dates(clean):
    """Parse a Series of date strings (NaN = missing) in any of DATE_SHAPES; NaT if none fits."""
    out = pd.Series(pd.NaT, index=clean.index, dtype="datetime64[ns]")
    for pattern, fmt in DATE_SHAPES:
        rest = clean.notna() & out.isna()
        hit = rest & clean.str.match(pattern, na=False)
        if hit.any():
            out[hit] = pd.to_datetime(clean[hit], format=fmt, errors="coerce")
    return out


def _convert(series, kind, keep=()):
    """Return (typed values, is_null mask, is_invalid mask)."""
    s = series.astype(str).str.strip()
    null = _null_mask(s, keep)
    if kind == "str":
        return s, null, pd.Series(False, index=s.index)

    clean = s.where(~null)
    if kind in ("int", "float", "binary"):
        num = pd.to_numeric(clean, errors="coerce")
        invalid = ~null & num.isna()
        if kind == "int":
            invalid |= num.notna() & (num % 1 != 0)
        if kind == "binary":
            invalid |= num.notna() & ~num.isin([0, 1])
        return num, null, invalid

    if kind == "date":
        parsed = parse_dates(clean)
    else:
        parsed = pd.to_datetime(clean, format=DATETIME_FORMAT, errors="coerce")
    return parsed, null, ~null & parsed.isna()


def _out_of_range(typed, bounds):
    lo, hi = bounds
    bad = pd.Series(False, index=typed.index)
    if lo is not None:
        bad |= typed < lo
    if hi is not None:
        bad |= typed > hi
    return bad


def _check_column(name, series, spec):
    typed, null, invalid = _convert(series, spec["type"], spec.get("keep_tokens", ()))
    ok = ~null & ~invalid
    checks = []
    severity = "warn" if spec.get("lenient") else "error"
    if spec["required"]:
        checks.append((f"{name}:null", "error", null))
    checks.append((f"{name}:invalid_{spec['type']}", severity, invalid))
    if "pattern" in spec:
        checks.append((f"{name}:pattern", severity, ok & ~typed.str.match(spec["pattern"])))
    if "allowed" in spec:
        checks.append((f"{name}:not_allowed", severity, ok & ~typed.isin(spec["allowed"])))
    if "expected" in spec:
        checks.append((f"{name}:unexpected_value", "warn", ok & ~typed.isin(spec["expected"])))
    if "hard_range" in spec:
        checks.append((f"{name}:impossible_value", severity, ok & _out_of_range(typed, spec["hard_range"])))
    if "range" in spec:
        checks.append((f"{name}:out_of_usual_range", "warn", ok & _out_of_range(typed, spec["range"])))
    return typed, checks


def validate_frame(df, contract, seen=None):
    """Return a list of (rule_name, severity, bool_mask). `seen` carries the
    keys already met in previous chunks (uniqueness across chunks)."""
    typed, checks = {}, []
    for name, spec in contract["columns"].items():
        typed[name], column_checks = _check_column(name, df[name], spec)
        checks.extend(column_checks)

    typed_df = pd.DataFrame(typed)
    for rule_name, severity, function in contract.get("rules", []):
        checks.append((rule_name, severity, function(typed_df).fillna(False).astype(bool)))

    if seen is not None:
        for severity, key_sets in (("error", contract.get("unique", [])),
                                   ("warn", contract.get("warn_unique", []))):
            for columns in key_sets:
                key = (df[columns[0]] if len(columns) == 1
                       else df[columns].apply("|".join, axis=1))
                known = seen.setdefault(tuple(columns), set())
                duplicate = key.duplicated() | key.isin(known)
                known.update(key)
                checks.append((f"duplicate_key:{'+'.join(columns)}", severity, duplicate))
    return checks


def split_frame(df, checks):
    """Return (valid_df, rejected_df_with_reason, error_counts, warning_counts)."""
    errors = [(n, m) for n, s, m in checks if s == "error"]
    warnings = [(n, m) for n, s, m in checks if s == "warn"]

    reject = pd.Series(False, index=df.index)
    for _, mask in errors:
        reject |= mask

    reasons = pd.Series("", index=df.index[reject])
    for rule_name, mask in errors:
        hit = mask[reject]
        reasons = reasons.where(~hit, reasons + rule_name + ";")

    rejected = df[reject].assign(_reject_reason=reasons.str.rstrip(";"))
    error_counts = {n: int(m.sum()) for n, m in errors if m.any()}
    # Warnings are only counted on rows that are kept.
    warning_counts = {n: int((m & ~reject).sum()) for n, m in warnings if (m & ~reject).any()}
    return df[~reject], rejected, error_counts, warning_counts


def _drop_exact_duplicates(df, seen_hashes):
    """Drop rows identical (on data columns) to an earlier row, across chunks."""
    columns = [c for c in df.columns if not c.startswith("_")]
    hashes = pd.util.hash_pandas_object(df[columns], index=False)
    duplicate = hashes.duplicated() | hashes.isin(seen_hashes)
    seen_hashes.update(hashes.tolist())
    return df[~duplicate], int(duplicate.sum())


def _check_schema(name, columns, contract):
    data_columns = [c for c in columns if not c.startswith("_")]
    missing = [c for c in contract["columns"] if c not in data_columns]
    if missing:
        raise ValidationError(f"{name}: missing columns {missing}")
    return [c for c in data_columns if c not in contract["columns"]]


# =============================================================================
# PATHS AND STATE
# =============================================================================

def validated_dir(mode, name):
    return ing.LAKE_DIR / "validated" / mode / name


def quarantine_dir(mode, name):
    return ing.LAKE_DIR / "quarantine" / mode / name


def report_dir():
    return ing.LAKE_DIR / "validation_reports"


def state_path():
    return ing.state_dir() / "validation_state.json"


def _save_report(filename, report):
    ing._write_json(report_dir() / filename, report)


# =============================================================================
# BATCH VALIDATION
# =============================================================================

def validate_dataset_batch(name, force=False):
    contract = CONTRACTS[name]
    entry = ing.get_latest_batch(name)
    if entry is None:
        raise ValidationError(f"{name}: no ingested batch found (run ingestion first)")

    state = ing._load_json(state_path())
    if not force and state.get("batch", {}).get(name) == entry["batch_id"]:
        logger.info("[validate-batch] %s already validated -> skipped", name)
        return {"dataset": name, "status": "SKIPPED"}

    source = Path(entry["path"])
    extra_columns = _check_schema(name, list(pd.read_csv(source, nrows=0).columns), contract)

    valid_path = validated_dir("batch", name) / f"{entry['batch_id']}.csv"
    reject_path = quarantine_dir("batch", name) / f"{entry['batch_id']}.csv"
    valid_path.parent.mkdir(parents=True, exist_ok=True)
    reject_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_valid, tmp_reject = valid_path.with_suffix(".tmp"), reject_path.with_suffix(".tmp")
    tmp_reject.unlink(missing_ok=True)
    reject_path.unlink(missing_ok=True)   # no stale quarantine file from an earlier run

    validated_at = ing._utc_now().isoformat()
    seen, seen_rows, errors, warnings = {}, set(), Counter(), Counter()
    rows_read = total = n_valid = n_rejected = n_duplicates = 0
    first_valid = True
    reject_file = None

    try:
        with open(tmp_valid, "w", encoding="utf-8", newline="") as valid_file:
            for chunk in pd.read_csv(source, dtype=str, keep_default_na=False,
                                     chunksize=CHUNK_SIZE):
                rows_read += len(chunk)
                chunk, dropped = _drop_exact_duplicates(chunk, seen_rows)
                n_duplicates += dropped
                if chunk.empty:
                    continue

                checks = validate_frame(chunk, contract, seen)
                valid, rejected, error_counts, warning_counts = split_frame(chunk, checks)
                errors.update(error_counts)
                warnings.update(warning_counts)
                total += len(chunk)
                n_valid += len(valid)
                n_rejected += len(rejected)

                valid.assign(_validated_at=validated_at).to_csv(
                    valid_file, header=first_valid, index=False)
                first_valid = False

                if len(rejected):
                    if reject_file is None:
                        reject_file = open(tmp_reject, "w", encoding="utf-8", newline="")
                        header = True
                    else:
                        header = False
                    rejected.to_csv(reject_file, header=header, index=False)
    finally:
        if reject_file is not None:
            reject_file.close()

    tmp_valid.replace(valid_path)
    if n_rejected:
        tmp_reject.replace(reject_path)

    reject_rate = n_rejected / total if total else 0.0
    limit = contract.get("max_reject_rate", DEFAULT_MAX_REJECT_RATE)
    report = {
        "dataset": name, "mode": "batch", "batch_id": entry["batch_id"],
        "rows_read": rows_read, "duplicates_dropped": n_duplicates,
        "rows": total, "valid": n_valid, "rejected": n_rejected,
        "reject_rate": round(reject_rate, 4), "max_reject_rate": limit,
        "errors": dict(errors), "warnings": dict(warnings),
        "unexpected_columns": extra_columns, "validated_at": validated_at,
        "status": "OK" if reject_rate <= limit else "FAILED_THRESHOLD",
    }
    _save_report(f"{name}_{entry['batch_id']}.json", report)

    logger.info("[validate-batch] %s: %d rows read, %d exact duplicates dropped, %d valid, "
                "%d rejected (%.1f%%), %d warning type(s)",
                name, rows_read, n_duplicates, n_valid, n_rejected, 100 * reject_rate, len(warnings))

    if reject_rate > limit:
        raise ValidationError(
            f"{name}: reject rate {reject_rate:.1%} exceeds {limit:.0%}. "
            f"See data_lake/validation_reports/{name}_{entry['batch_id']}.json")

    state = ing._load_json(state_path())
    state.setdefault("batch", {})[name] = entry["batch_id"]
    ing._write_json(state_path(), state)
    return {"dataset": name, "status": "VALIDATED", "rows": rows_read,
            "duplicates_dropped": n_duplicates, "valid": n_valid, "rejected": n_rejected}


def validate_batch(datasets=None, force=False):
    """Validate the latest ingested batch of every dataset."""
    results, failures = [], []
    for name in datasets or CONTRACTS:
        try:
            results.append(validate_dataset_batch(name, force=force))
        except Exception as error:
            logger.exception("[validate-batch] %s failed", name)
            failures.append(f"{name}: {error}")
    if failures:
        raise ValidationError("Batch validation failed -> " + " | ".join(failures))
    return results


# =============================================================================
# STREAM VALIDATION
# =============================================================================
# Processes the JSONL micro-batches not yet validated (watermark = last file
# name, file names start with a timestamp). Duplicate deliveries (same
# _event_id) are dropped and counted, not quarantined.

def _read_events(path):
    with open(path, encoding="utf-8") as f:
        records = [json.loads(line) for line in f if line.strip()]
    return pd.DataFrame(records).astype(str)


def _write_jsonl(df, path):
    tmp = path.with_suffix(".tmp")
    df.to_json(tmp, orient="records", lines=True, force_ascii=False)
    tmp.replace(path)


def validate_dataset_stream(name):
    contract = CONTRACTS[name]
    files = sorted(ing.raw_stream_dir(name).glob("*.jsonl"))
    state = ing._load_json(state_path())
    watermark = state.get("stream", {}).get(name)
    new_files = [f for f in files if watermark is None or f.name > watermark]

    if not new_files:
        return {"dataset": name, "status": "NOTHING_NEW", "files": 0}

    validated_dir("stream", name).mkdir(parents=True, exist_ok=True)
    quarantine_dir("stream", name).mkdir(parents=True, exist_ok=True)
    validated_at = ing._utc_now().isoformat()
    errors, warnings = Counter(), Counter()
    total = n_valid = n_rejected = n_duplicates = 0

    for path in new_files:
        df = _read_events(path)
        if df.empty:
            continue
        _check_schema(name, list(df.columns), contract)

        before = len(df)
        df = df.drop_duplicates("_event_id")
        n_duplicates += before - len(df)

        checks = validate_frame(df, contract, seen=None)   # no cross-file uniqueness on streams
        valid, rejected, error_counts, warning_counts = split_frame(df, checks)
        errors.update(error_counts)
        warnings.update(warning_counts)
        total += len(df)
        n_valid += len(valid)
        n_rejected += len(rejected)

        if len(valid):
            _write_jsonl(valid.assign(_validated_at=validated_at),
                         validated_dir("stream", name) / path.name)
        if len(rejected):
            _write_jsonl(rejected, quarantine_dir("stream", name) / path.name)

        state = ing._load_json(state_path())
        state.setdefault("stream", {})[name] = path.name
        ing._write_json(state_path(), state)

    reject_rate = n_rejected / total if total else 0.0
    limit = contract.get("max_reject_rate", DEFAULT_MAX_REJECT_RATE)
    report = {
        "dataset": name, "mode": "stream", "files": len(new_files),
        "events": total, "valid": n_valid, "rejected": n_rejected,
        "duplicates_dropped": n_duplicates, "reject_rate": round(reject_rate, 4),
        "max_reject_rate": limit, "errors": dict(errors), "warnings": dict(warnings),
        "validated_at": validated_at,
        "status": "OK" if reject_rate <= limit else "FAILED_THRESHOLD",
    }
    _save_report(f"{name}_stream_{ing._utc_now().strftime('%Y%m%dT%H%M%S%fZ')}.json", report)

    logger.info("[validate-stream] %s: %d file(s), %d events, %d valid, %d rejected, %d duplicates dropped",
                name, len(new_files), total, n_valid, n_rejected, n_duplicates)

    if reject_rate > limit:
        raise ValidationError(f"{name}: stream reject rate {reject_rate:.1%} exceeds {limit:.0%}")
    return {"dataset": name, "status": "VALIDATED", "files": len(new_files),
            "events": total, "valid": n_valid, "rejected": n_rejected,
            "duplicates_dropped": n_duplicates}


def validate_stream(datasets=None):
    results, failures = [], []
    for name in datasets or ing.STREAM_DATASETS:
        try:
            results.append(validate_dataset_stream(name))
        except Exception as error:
            logger.exception("[validate-stream] %s failed", name)
            failures.append(f"{name}: {error}")
    if failures:
        raise ValidationError("Stream validation failed -> " + " | ".join(failures))
    return results


# =============================================================================
# PROFILING (helps tune the contract)
# =============================================================================

def profile(datasets=None, sample_rows=200_000):
    for name in datasets or CONTRACTS:
        entry = ing.get_latest_batch(name)
        if entry is None:
            print(f"\n{name}: not ingested yet")
            continue
        df = pd.read_csv(entry["path"], dtype=str, keep_default_na=False, nrows=sample_rows)
        data_columns = [c for c in df.columns if not c.startswith("_")]
        duplicates = int(df[data_columns].duplicated().sum())
        print("\n" + "=" * 78)
        print(f"{name}: {len(df)} rows profiled | fully duplicated rows: {duplicates}")
        for column in data_columns:
            s = df[column].str.strip()
            is_null = _null_mask(s)
            distinct = s.nunique()
            numbers = pd.to_numeric(s.where(~is_null), errors="coerce")
            line = f"  {column[:30]:30} null={int(is_null.sum()):<6} distinct={distinct:<7}"
            if numbers.notna().mean() > 0.9:
                line += f" min={numbers.min():.4g} max={numbers.max():.4g} mean={numbers.mean():.4g}"
            elif distinct <= 300:
                top = {k[:22]: int(v) for k, v in s[~is_null].value_counts().head(8).items()}
                line += f" top={top}"
            else:
                sample = [v[:25] for v in s[~is_null].sample(3, random_state=0)]
                line += f" sample={sample}"
            print(line)


def show_summary(datasets=None):
    """Print the latest batch report of each dataset (rules sorted by count)."""
    reports = [json.loads(p.read_text(encoding="utf-8"))
               for p in report_dir().glob("*.json")] if report_dir().exists() else []
    for name in datasets or CONTRACTS:
        mine = [r for r in reports if r["dataset"] == name and r["mode"] == "batch"]
        if not mine:
            print(f"\n{name}: no batch report yet")
            continue
        r = max(mine, key=lambda x: x["validated_at"])
        print("\n" + "=" * 78)
        print(f"{name}: read={r['rows_read']} duplicates_dropped={r['duplicates_dropped']} "
              f"valid={r['valid']} rejected={r['rejected']} ({r['reject_rate']:.1%})")
        for title, counts in (("REJECTED because of", r["errors"]), ("WARNINGS (rows kept)", r["warnings"])):
            if counts:
                print(f"  {title}:")
                for rule, count in sorted(counts.items(), key=lambda kv: -kv[1])[:15]:
                    print(f"    {count:>9}  {rule}")


# =============================================================================
# COMMAND LINE
# =============================================================================

def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Validation step (data contract)")
    sub = parser.add_subparsers(dest="mode", required=True)

    b = sub.add_parser("batch", help="validate the latest ingested batches")
    b.add_argument("--datasets", nargs="*", default=None)
    b.add_argument("--force", action="store_true")

    s = sub.add_parser("stream", help="validate new stream micro-batches")
    s.add_argument("--datasets", nargs="*", default=None)

    p = sub.add_parser("profile", help="print column statistics of the raw data")
    p.add_argument("--datasets", nargs="*", default=None)

    r = sub.add_parser("summary", help="print the latest validation report per dataset")
    r.add_argument("--datasets", nargs="*", default=None)

    args = parser.parse_args()
    if args.mode == "batch":
        for result in validate_batch(args.datasets, force=args.force):
            print(result)
    elif args.mode == "stream":
        for result in validate_stream(args.datasets):
            print(result)
    elif args.mode == "summary":
        show_summary(args.datasets)
    else:
        profile(args.datasets)


if __name__ == "__main__":
    main()