"""
Ingestion step of the predictive-maintenance pipeline .
"""
import argparse
import hashlib
import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)


# =============================================================================
# CONFIGURATION
# =============================================================================

PROJECT_ROOT = Path(os.getenv("PROJECT_ROOT", Path(__file__).resolve().parents[1]))
DATA_DIR = Path(os.getenv("DATA_DIR", PROJECT_ROOT / "data"))
LAKE_DIR = Path(os.getenv("LAKE_DIR", PROJECT_ROOT / "data_lake"))

# Share of streamed events receiving an injected fault (0 = clean stream).
STREAM_FAULT_RATE = float(os.getenv("STREAM_FAULT_RATE", "0"))

# Files are matched with glob patterns, so exact file names do not matter.
DATASETS = {
    "operating_conditions": {
        "pattern": "Industrial Operating Conditions*.csv",
        "streamable": True, "batch_size": 50,
    },
    "equipment_anomaly": {
        "pattern": "equipment_anomaly_data*.csv",
        "streamable": True, "batch_size": 50,
    },
    "sensor_measurements": {
        "pattern": "Timestamped Sensor Measurements*.csv",
        "streamable": True, "batch_size": 20,
    },
    "equipment_metadata": {
        "pattern": "Equipment & Sensor Metadata*.csv",
        "streamable": False,
    },
    "maintenance_history": {
        "pattern": "Industrial Maintenance History*.csv",
        "streamable": False,
    },
}

STREAM_DATASETS = [n for n, s in DATASETS.items() if s["streamable"]]


def raw_batch_dir(name):
    return LAKE_DIR / "raw" / "batch" / name


def raw_stream_dir(name):
    return LAKE_DIR / "raw" / "stream" / name


def state_dir():
    return LAKE_DIR / "_state"


def manifest_path():
    return state_dir() / "batch_manifest.json"


def checkpoint_path():
    return state_dir() / "stream_checkpoint.json"


# =============================================================================
# SHARED HELPERS
# =============================================================================

class IngestionError(Exception):
    """Raised when a dataset cannot be ingested."""


def _utc_now():
    return datetime.now(timezone.utc)


def _find_source_file(name):
    spec = DATASETS.get(name)
    if spec is None:
        raise IngestionError(f"Unknown dataset '{name}'")

    matches = sorted(DATA_DIR.glob(spec["pattern"]), key=lambda p: p.stat().st_mtime)
    if not matches:
        raise IngestionError(f"No file matching '{spec['pattern']}' in {DATA_DIR}")
    if len(matches) > 1:
        logger.warning("Several files match '%s'; using %s", name, matches[-1].name)
    return matches[-1]


def _sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _detect_encoding(path):
    try:
        path.read_bytes().decode("utf-8-sig")
        return "utf-8-sig"
    except UnicodeDecodeError:
        return "latin-1"


def _detect_separator(path, encoding):
    # SKAB files use ';', the others use ','.
    with open(path, encoding=encoding, newline="") as f:
        header = f.readline()
    return max([",", ";", "\t"], key=header.count)


def _read_raw(path, skiprows=None, nrows=None):
    """Read a CSV as text. Raw layer = no typing, no cleaning
    (that is the job of the data-contract step)."""
    encoding = _detect_encoding(path)
    return pd.read_csv(
        path,
        sep=_detect_separator(path, encoding),
        encoding=encoding,
        dtype=str,
        keep_default_na=False,
        skiprows=skiprows,
        nrows=nrows,
    )


def _load_json(path):
    if not path.exists():
        return {}
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def _write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, default=str)
    os.replace(tmp, path)


# =============================================================================
# 1. BATCH INGESTION
# =============================================================================
# Immutable snapshots + lineage columns (_batch_id, _source_file, _ingested_at).
# A manifest keyed by SHA-256 makes re-runs idempotent.

def ingest_dataset(name, force=False):
    source = _find_source_file(name)
    digest = _sha256(source)

    manifest = _load_json(manifest_path())
    entries = manifest.setdefault(name, [])

    if not force and any(e["sha256"] == digest for e in entries):
        logger.info("[batch] %s unchanged -> skipped", name)
        return {"dataset": name, "status": "SKIPPED", "rows": 0}

    df = _read_raw(source)
    if df.empty:
        raise IngestionError(f"{source.name} contains no data rows")

    now = _utc_now()
    batch_id = now.strftime("%Y%m%dT%H%M%S%fZ")
    df["_batch_id"] = batch_id
    df["_source_file"] = source.name
    df["_ingested_at"] = now.isoformat()

    out_dir = raw_batch_dir(name)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{batch_id}.csv"
    tmp_path = out_path.with_suffix(".tmp")
    df.to_csv(tmp_path, index=False, encoding="utf-8")
    tmp_path.replace(out_path)

    entries.append({
        "batch_id": batch_id,
        "path": str(out_path),
        "source_file": source.name,
        "sha256": digest,
        "rows": len(df),
        "columns": [c for c in df.columns if not c.startswith("_")],
        "ingested_at": now.isoformat(),
    })
    _write_json(manifest_path(), manifest)

    logger.info("[batch] %s -> %s (%d rows)", name, out_path.name, len(df))
    return {"dataset": name, "status": "INGESTED", "rows": len(df), "path": str(out_path)}


def ingest_batch(datasets=None, force=False):
    """Ingest every dataset. Tries all of them, then raises if any failed."""
    results, failures = [], []
    for name in datasets or DATASETS:
        try:
            results.append(ingest_dataset(name, force=force))
        except Exception as error:
            logger.exception("[batch] %s failed", name)
            failures.append(f"{name}: {error}")
    if failures:
        raise IngestionError("Batch ingestion failed -> " + " | ".join(failures))
    return results


def get_latest_batch(name):
    """For downstream steps: newest manifest entry of a dataset (or None)."""
    entries = _load_json(manifest_path()).get(name, [])
    return entries[-1] if entries else None


# =============================================================================
# 2. STREAMING SIMULATION
# =============================================================================
# Each call emits one micro-batch as a JSONL file. A checkpoint stores the next
# offset per dataset; it is advanced only after the file is written
# (at-least-once delivery).

def reset_checkpoint(name=None):
    checkpoint = {} if name is None else _load_json(checkpoint_path())
    checkpoint.pop(name, None)
    _write_json(checkpoint_path(), checkpoint)


def _inject_faults(records, rate, rng):
    """Corrupt a share of events: blank / bad token / duplicate delivery."""
    if rate <= 0:
        return records
    out = []
    for rec in records:
        out.append(rec)
        if rng.random() < rate:
            fields = [k for k in rec if not k.startswith("_")]
            rec[rng.choice(fields)] = rng.choice(["", "N/A", "-999"])
            if rng.random() < 0.3:
                out.append(dict(rec))  # same _event_id -> duplicate
    return out


def emit_micro_batch(name, batch_size=None, loop=True, fault_rate=0.0, rng=None):
    spec = DATASETS.get(name)
    if spec is None or not spec["streamable"]:
        raise IngestionError(f"Dataset '{name}' is not streamable")

    batch_size = batch_size or spec.get("batch_size", 50)
    rng = rng or random
    source = _find_source_file(name)

    checkpoint = _load_json(checkpoint_path())
    state = checkpoint.get(name, {"offset": 0, "epoch": 0})

    df = _read_raw(source, skiprows=range(1, state["offset"] + 1), nrows=batch_size)

    if df.empty:  # end of file
        if not loop:
            return {"dataset": name, "status": "EXHAUSTED", "events": 0}
        state = {"offset": 0, "epoch": state["epoch"] + 1}
        df = _read_raw(source, nrows=batch_size)
        if df.empty:
            raise IngestionError(f"{source.name} contains no data rows")
        logger.info("[stream] %s reached the end, replaying (epoch %d)", name, state["epoch"])

    start = state["offset"]
    emitted_at = _utc_now()
    records = df.to_dict("records")
    for i, rec in enumerate(records):
        rec.update({
            "_event_id": str(uuid.uuid4()),
            "_dataset": name,
            "_source_offset": start + i,
            "_epoch": state["epoch"],
            "_emitted_at": emitted_at.isoformat(),
        })
    events = _inject_faults(records, fault_rate, rng)

    out_dir = raw_stream_dir(name)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{emitted_at.strftime('%Y%m%dT%H%M%S%fZ')}_off{start:09d}.jsonl"
    tmp_path = out_path.with_suffix(".tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        for event in events:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")
    tmp_path.replace(out_path)

    # Commit the offset only after the data is safely on disk.
    state["offset"] = start + len(records)
    checkpoint[name] = state
    _write_json(checkpoint_path(), checkpoint)

    logger.info("[stream] %s -> %s (%d events, offset %d)",
                name, out_path.name, len(events), state["offset"])
    return {"dataset": name, "status": "EMITTED", "events": len(events),
            "next_offset": state["offset"], "path": str(out_path)}


def ingest_stream(datasets=None, fault_rate=None):
    """One streaming tick over all streamable datasets."""
    fault_rate = STREAM_FAULT_RATE if fault_rate is None else fault_rate
    results, failures = [], []
    for name in datasets or STREAM_DATASETS:
        try:
            results.append(emit_micro_batch(name, fault_rate=fault_rate))
        except Exception as error:
            logger.exception("[stream] %s failed", name)
            failures.append(f"{name}: {error}")
    if failures:
        raise IngestionError("Stream ingestion failed -> " + " | ".join(failures))
    return results


def run_continuous(datasets=None, interval=2.0, max_batches=None, fault_rate=None):
    """Standalone demo mode: one micro-batch every `interval` seconds."""
    count = 0
    try:
        while max_batches is None or count < max_batches:
            ingest_stream(datasets, fault_rate)
            count += 1
            time.sleep(interval)
    except KeyboardInterrupt:
        logger.info("[stream] stopped by user")


# =============================================================================
# COMMAND LINE
# =============================================================================

def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Ingestion step (batch + streaming simulation)")
    sub = parser.add_subparsers(dest="mode", required=True)

    b = sub.add_parser("batch", help="ingest CSV files once")
    b.add_argument("--datasets", nargs="*", default=None)
    b.add_argument("--force", action="store_true", help="re-ingest unchanged files")

    s = sub.add_parser("stream", help="simulate streaming ingestion")
    s.add_argument("--datasets", nargs="*", default=None)
    s.add_argument("--interval", type=float, default=2.0)
    s.add_argument("--batches", type=int, default=None, help="stop after N ticks")
    s.add_argument("--fault-rate", type=float, default=None)
    s.add_argument("--reset", action="store_true", help="reset stream checkpoints first")

    args = parser.parse_args()
    if args.mode == "batch":
        for result in ingest_batch(args.datasets, force=args.force):
            print(result)
    else:
        if args.reset:
            reset_checkpoint()
        run_continuous(args.datasets, args.interval, args.batches, args.fault_rate)


if __name__ == "__main__":
    main()
