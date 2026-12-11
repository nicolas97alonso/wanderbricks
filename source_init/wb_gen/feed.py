"""Collect generated files, defects and expected state for one feed; write them to staging.

Layout written by `write_output`:
    <staging_dir>/<feed>/batch_NNN/<file>          data files, released later by 07_release_batch
    <manifest_dir>/<feed>/manifest.json            contract, batches, files, defects, expected changes
    <manifest_dir>/<feed>/expected_state_batch_NNN.jsonl
"""

import json
import os
from dataclasses import dataclass, field

from .common import canonical_json, sha256_bytes, to_jsonable
from .config import GenConfig

CONTRACT_FIELDS = (
    "source_system",
    "file_format",
    "delivery",  # snapshot | incremental | append_only | cdc
    "grain",
    "keys",
    "ordering",
    "timestamp_semantics",
    "delete_semantics",
)


@dataclass
class BatchBuilder:
    feed_code: str
    number: int
    description: str
    files: list = field(default_factory=list)
    defects: list = field(default_factory=list)
    expected_changes: dict = field(default_factory=dict)
    schema_changes: list = field(default_factory=list)
    schema: object = None
    expected_state: dict | None = None
    _state_bytes: bytes | None = None

    @property
    def name(self) -> str:
        return f"batch_{self.number:03d}"

    def add_file(self, name: str, content: bytes, rows: int, note: str = "") -> str:
        if "/" in name or name.startswith(("_", ".")):
            raise ValueError(f"file name {name!r} must be a plain name not starting with _ or .")
        if any(f["name"] == name for f in self.files):
            raise ValueError(f"duplicate file name {name!r} in {self.name}")
        self.files.append(
            {
                "name": name,
                "path": f"{self.name}/{name}",
                "rows": rows,
                "bytes": len(content),
                "sha256": sha256_bytes(content),
                "note": note,
                "_content": content,
            }
        )
        return name

    def add_defect(self, kind: str, description: str, keys: list, expected_handling: str, file: str | None = None) -> str:
        """Record an intentional defect. Returns its stable id, e.g. PAY-004-02."""
        defect_id = f"{self.feed_code}-{self.number:03d}-{len(self.defects) + 1:02d}"
        self.defects.append(
            {
                "defect_id": defect_id,
                "kind": kind,
                "description": description,
                "file": file,
                "record_keys": to_jsonable(keys),
                "record_count": len(keys),
                "expected_handling": expected_handling,
            }
        )
        return defect_id

    def set_expected_state(self, records: list[dict], key: list[str], note: str = "") -> None:
        """Final source state after this batch is applied (current rows only, deletes removed)."""
        ordered = sorted(records, key=lambda r: canonical_json([r.get(k) for k in key]))
        data = "".join(canonical_json(r) + "\n" for r in ordered).encode()
        self._state_bytes = data
        self.expected_state = {
            "file": f"expected_state_{self.name}.jsonl",
            "key": key,
            "rows": len(ordered),
            "sha256": sha256_bytes(data),
            "note": note,
        }

    def to_manifest(self) -> dict:
        return {
            "batch": self.name,
            "description": self.description,
            "files": [{k: v for k, v in f.items() if k != "_content"} for f in self.files],
            "file_count": len(self.files),
            "row_count": sum(f["rows"] for f in self.files),
            "expected_changes": to_jsonable(self.expected_changes),
            "schema": to_jsonable(self.schema),
            "schema_changes": self.schema_changes,
            "defects": self.defects,
            "expected_state": self.expected_state,
        }


@dataclass
class FeedOutput:
    feed: str
    data_files: list[tuple[str, bytes]]  # (path relative to <staging>/<feed>/, content)
    manifest_files: list[tuple[str, bytes]]  # (path relative to <manifests>/<feed>/, content)
    manifest: dict


class FeedBuilder:
    def __init__(self, feed: str, code: str, cfg: GenConfig, contract: dict, notes: list[str] | None = None):
        missing = [f for f in CONTRACT_FIELDS if f not in contract]
        if missing:
            raise ValueError(f"contract for {feed} is missing {missing}")
        self.feed, self.code, self.cfg = feed, code, cfg
        self.contract = contract
        self.notes = notes or []
        self.batches: list[BatchBuilder] = []

    def batch(self, number: int, description: str) -> BatchBuilder:
        if self.batches and number != self.batches[-1].number + 1:
            raise ValueError(f"batches must be consecutive, got {number} after {self.batches[-1].number}")
        if not self.batches and number != 1:
            raise ValueError("first batch must be 1")
        b = BatchBuilder(self.code, number, description)
        self.batches.append(b)
        return b

    def build(self) -> FeedOutput:
        data_files, manifest_files = [], []
        for b in self.batches:
            if not b.files:
                raise ValueError(f"{self.feed} {b.name} has no files")
            data_files += [(f["path"], f["_content"]) for f in b.files]
            if b._state_bytes is not None:
                manifest_files.append((b.expected_state["file"], b._state_bytes))
        manifest = {
            "feed": self.feed,
            "feed_code": self.code,
            "seed": self.cfg.seed,
            "size": self.cfg.size,
            "source_schema": self.cfg.source_schema,
            "contract": to_jsonable(self.contract),
            "notes": self.notes,
            "batches": [b.to_manifest() for b in self.batches],
        }
        manifest_files.append(("manifest.json", json.dumps(manifest, indent=2, sort_keys=True).encode()))
        return FeedOutput(self.feed, data_files, manifest_files, manifest)


def write_output(out: FeedOutput, cfg: GenConfig) -> dict:
    """Write a feed to staging and manifests. Refuses to overwrite an existing feed for this run."""
    data_dir = f"{cfg.staging_dir}/{out.feed}"
    manifest_dir = f"{cfg.manifest_dir}/{out.feed}"
    for d in (data_dir, manifest_dir):
        if os.path.exists(d):
            raise FileExistsError(f"{d} already exists. Generated data is immutable; reset run {cfg.run_id!r} first.")
    for base, files in ((data_dir, out.data_files), (manifest_dir, out.manifest_files)):
        for rel, content in files:
            path = f"{base}/{rel}"
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as fh:
                fh.write(content)
    return {"feed": out.feed, "data_dir": data_dir, "manifest_dir": manifest_dir, "files": len(out.data_files)}


def summarize(out: FeedOutput) -> list[dict]:
    """One row per batch for display in a notebook."""
    return [
        {
            "feed": out.feed,
            "batch": b["batch"],
            "files": b["file_count"],
            "rows": b["row_count"],
            "defects": len(b["defects"]),
            "expected_state_rows": (b["expected_state"] or {}).get("rows"),
            "description": b["description"],
        }
        for b in out.manifest["batches"]
    ]
