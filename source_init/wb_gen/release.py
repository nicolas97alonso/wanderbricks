"""Publish staged batches into the watched inbox, one feed + batch at a time, and reset a run.

Never touches checkpoints, schema tracking or anything outside this run's
_staged/, inbox/ and _manifests/ directories.
"""

import json
import os
import shutil
from datetime import datetime, timezone

from .common import sha256_bytes
from .config import GenConfig

NOT_RELEASABLE = {"azure_sql"}  # SQL scripts are applied to the database, see AZURE_SQL.md


def _manifest(cfg: GenConfig, feed: str) -> dict:
    path = f"{cfg.manifest_dir}/{feed}/manifest.json"
    if not os.path.exists(path):
        raise FileNotFoundError(f"no manifest for feed {feed!r} in run {cfg.run_id!r}: {path}")
    with open(path) as fh:
        return json.load(fh)


def _sha256_file(path: str) -> str:
    with open(path, "rb") as fh:
        return sha256_bytes(fh.read())


def batch_name(batch: int) -> str:
    return f"batch_{batch:03d}"


def status(cfg: GenConfig) -> list[dict]:
    """One row per staged feed: how many batches exist, which are released, what is next."""
    rows = []
    staged_root = cfg.staging_dir
    if not os.path.isdir(staged_root):
        return rows
    for feed in sorted(os.listdir(staged_root)):
        if feed in NOT_RELEASABLE or not os.path.isdir(f"{staged_root}/{feed}"):
            continue
        staged = sorted(d for d in os.listdir(f"{staged_root}/{feed}") if d.startswith("batch_"))
        inbox = f"{cfg.inbox_dir}/{feed}"
        released = sorted(d for d in os.listdir(inbox) if d.startswith("batch_")) if os.path.isdir(inbox) else []
        pending = [d for d in staged if d not in released]
        rows.append({"feed": feed, "staged": len(staged), "released": ", ".join(released) or "-",
                     "next": pending[0] if pending else "-"})
    return rows


def release_batch(cfg: GenConfig, feed: str, batch: int, dry_run: bool = False) -> dict:
    """Copy staged <feed>/batch_NNN into inbox/<run_id>/<feed>/batch_NNN.

    Refuses: unknown feed, overwrite or repeated release, skipping a batch, files whose
    hash differs from the manifest. Release only while ingestion for this feed is stopped:
    the copy is file by file, not atomic.
    """
    if feed in NOT_RELEASABLE:
        raise ValueError(f"{feed} is not released through the inbox; apply its SQL scripts to the database (AZURE_SQL.md)")
    name = batch_name(batch)
    src = f"{cfg.staging_dir}/{feed}/{name}"
    dst = f"{cfg.inbox_dir}/{feed}/{name}"
    if not os.path.isdir(src):
        raise FileNotFoundError(f"{src} not staged")
    if os.path.exists(dst):
        raise FileExistsError(f"{dst} already released; releases are immutable and never repeated")
    if batch > 1 and not os.path.isdir(f"{cfg.inbox_dir}/{feed}/{batch_name(batch - 1)}"):
        raise RuntimeError(f"release {batch_name(batch - 1)} of {feed} first; batches are released in order")

    entry = next((b for b in _manifest(cfg, feed)["batches"] if b["batch"] == name), None)
    if entry is None:
        raise RuntimeError(f"{name} of {feed} missing from manifest")
    expected = {f["name"]: f["sha256"] for f in entry["files"]}
    actual = sorted(os.listdir(src))
    if sorted(expected) != actual:
        raise RuntimeError(f"staged files {actual} differ from manifest {sorted(expected)}")
    for fname, sha in expected.items():
        if _sha256_file(f"{src}/{fname}") != sha:
            raise RuntimeError(f"{src}/{fname} hash differs from manifest; staged data was modified")

    result = {"feed": feed, "batch": name, "files": sorted(expected), "target": dst, "dry_run": dry_run}
    if dry_run:
        return result

    os.makedirs(dst)
    for fname, sha in sorted(expected.items()):
        shutil.copyfile(f"{src}/{fname}", f"{dst}/{fname}")
        if _sha256_file(f"{dst}/{fname}") != sha:
            raise RuntimeError(f"copy of {fname} is corrupt; inspect {dst} before retrying")

    result["released_at"] = datetime.now(timezone.utc).isoformat()
    with open(f"{cfg.manifest_dir}/_releases.jsonl", "a") as fh:
        fh.write(json.dumps(result) + "\n")
    return result


def reset_run(cfg: GenConfig, confirm: str) -> list[str]:
    """Delete this run's generated data only. Requires confirm == 'RESET <run_id>'.

    Does not touch checkpoints, schema tracking or tables: reset those yourself, or
    the next run's ingestion state will not match the data.
    """
    if confirm != f"RESET {cfg.run_id}":
        raise PermissionError(f"type exactly 'RESET {cfg.run_id}' to confirm")
    removed = []
    for path in (cfg.staging_dir, cfg.inbox_dir, cfg.manifest_dir):
        prefix = cfg.source_root.rstrip("/") + "/"
        if not path.startswith(prefix) or not path.endswith("/" + cfg.run_id):
            raise RuntimeError(f"refusing to delete unexpected path {path}")
        if os.path.exists(path):
            shutil.rmtree(path)
            removed.append(path)
    return removed
