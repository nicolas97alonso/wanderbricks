"""Check generated files against their manifests, independently of any student pipeline.

Pure Python: re-reads every staged file, recomputes hashes and record counts with
standard readers, and checks that released copies are byte-identical to staging.
"""

import csv
import io
import json
import os

from .common import sha256_bytes
from .config import GenConfig


def count_records(name: str, content: bytes) -> int | None:
    """Records as the manifest defines them. None for formats without a row notion (SQL)."""
    if name.endswith(".csv"):
        return sum(1 for _ in csv.reader(io.StringIO(content.decode("utf-8"), newline=""))) - 1
    if name.endswith(".ndjson"):
        return sum(1 for line in content.decode("utf-8").splitlines() if line.strip())
    if name.endswith(".json"):
        return len(json.loads(content)["data"])
    if name.endswith(".parquet"):
        import pyarrow.parquet as pq

        return pq.ParquetFile(io.BytesIO(content)).metadata.num_rows
    return None


def _finding(feed, batch, file, check, ok, detail=""):
    return {"feed": feed, "batch": batch, "file": file, "check": check, "status": "OK" if ok else "FAIL", "detail": detail}


def _read(path: str) -> bytes:
    with open(path, "rb") as fh:
        return fh.read()


def validate_feed(cfg: GenConfig, feed: str) -> list[dict]:
    out = []
    mdir = f"{cfg.manifest_dir}/{feed}"
    manifest = json.loads(_read(f"{mdir}/manifest.json"))
    staged_feed = f"{cfg.staging_dir}/{feed}"
    listed = set()
    for b in manifest["batches"]:
        batch = b["batch"]
        malformed = {d["file"] for d in b["defects"] if d["kind"] == "malformed_file"}
        for f in b["files"]:
            listed.add(f["path"])
            path = f"{staged_feed}/{f['path']}"
            if not os.path.exists(path):
                out.append(_finding(feed, batch, f["name"], "exists", False, path))
                continue
            data = _read(path)
            out.append(_finding(feed, batch, f["name"], "sha256", sha256_bytes(data) == f["sha256"]))
            if f["name"] in malformed:
                try:
                    count_records(f["name"], data)
                    out.append(_finding(feed, batch, f["name"], "malformed_as_declared", False, "file parsed cleanly"))
                except (ValueError, KeyError, UnicodeDecodeError):
                    out.append(_finding(feed, batch, f["name"], "malformed_as_declared", True))
            else:
                try:
                    n = count_records(f["name"], data)
                except Exception as exc:  # noqa: BLE001 - any parse failure is a finding
                    out.append(_finding(feed, batch, f["name"], "parse", False, repr(exc)))
                    continue
                if n is not None:
                    out.append(_finding(feed, batch, f["name"], "row_count", n == f["rows"], f"actual {n}, manifest {f['rows']}"))
            released = f"{cfg.inbox_dir}/{feed}/{f['path']}"
            if os.path.exists(released):
                out.append(_finding(feed, batch, f["name"], "released_identical", _read(released) == data))
        state = b.get("expected_state")
        if state:
            spath = f"{mdir}/{state['file']}"
            ok = os.path.exists(spath) and sha256_bytes(_read(spath)) == state["sha256"]
            out.append(_finding(feed, batch, state["file"], "expected_state_sha256", ok))
            if ok:
                rows = [json.loads(line) for line in _read(spath).decode().splitlines()]
                keys = [tuple(json.dumps(r.get(k), sort_keys=True) for k in state["key"]) for r in rows]
                out.append(_finding(feed, batch, state["file"], "expected_state_unique_keys", len(keys) == len(set(keys))))
                out.append(_finding(feed, batch, state["file"], "expected_state_rows", len(rows) == state["rows"]))
        else:
            out.append(_finding(feed, batch, "-", "expected_state_present", False))
    actual = {
        os.path.relpath(os.path.join(root, f), staged_feed)
        for root, _, files in os.walk(staged_feed)
        for f in files
    }
    extra = sorted(actual - listed)
    out.append(_finding(feed, "-", "-", "no_unlisted_files", not extra, ", ".join(extra)))
    return out


def validate_run(cfg: GenConfig) -> list[dict]:
    if not os.path.isdir(cfg.manifest_dir):
        raise FileNotFoundError(f"no manifests for run {cfg.run_id!r} at {cfg.manifest_dir}")
    out = []
    for feed in sorted(os.listdir(cfg.manifest_dir)):
        if os.path.isdir(f"{cfg.manifest_dir}/{feed}"):
            out += validate_feed(cfg, feed)
    return out
