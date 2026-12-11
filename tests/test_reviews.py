import io
import json
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from wb_gen.common import canonical_json
from wb_gen.feed import write_output
from wb_gen.reviews import generate_reviews


@pytest.fixture
def out(universe, cfg):
    return generate_reviews(universe, cfg)


def _files(out):
    return dict(out.data_files)


def _table(out, path) -> pa.Table:
    return pq.read_table(io.BytesIO(_files(out)[path]))


def _batch(out, n):
    return out.manifest["batches"][n - 1]


def _defects(out, kind):
    return [d for b in out.manifest["batches"] for d in b["defects"] if d["kind"] == kind]


def _state(out, n):
    name = _batch(out, n)["expected_state"]["file"]
    return [json.loads(line) for line in dict(out.manifest_files)[name].decode().splitlines()]


def _rows(out, n):
    return [r for f in _batch(out, n)["files"] for r in _table(out, f"batch_{n:03d}/{f['name']}").to_pylist()]


def test_files_parse_and_counts_match_manifest(out):
    assert len(out.manifest["batches"]) == 6
    for b in out.manifest["batches"]:
        assert len(b["files"]) >= 2
        for f in b["files"]:
            assert f["name"].endswith(".parquet") and not f["name"].startswith(("_", "."))
            assert _table(out, f["path"]).num_rows == f["rows"]


def test_schemas_per_batch(out):
    ts = pa.timestamp("us", tz="UTC")
    for path in _files(out):
        schema = _table(out, path).schema
        assert schema.field("created_at").type == ts and schema.field("updated_at").type == ts
        batch = int(path[6:9])
        assert ("helpful_votes" in schema.names) == (batch >= 4)
        assert schema.field("rating").type == (pa.string() if batch == 6 else pa.float64())
    assert _table(out, "batch_004/reviews_004_01.parquet").schema.field("helpful_votes").type == pa.int32()
    assert _table(out, "batch_004/reviews_004_02.parquet").schema.field("helpful_votes").type == pa.int64()
    assert _table(out, "batch_005/reviews_005_01.parquet").schema.field("helpful_votes").type == pa.int64()


def test_windows_and_source_rows(out, universe):
    delivered = sorted(r["review_id"] for n in (1, 2) for r in _rows(out, n))
    assert delivered == sorted(r["review_id"] for r in universe["reviews"])
    assert _batch(out, 1)["expected_state"]["rows"] + _batch(out, 2)["expected_changes"]["inserts"] == (
        _batch(out, 2)["expected_state"]["rows"]
    )


def test_duplicates_present(out):
    f1, f2 = (_table(out, f"batch_003/reviews_003_0{i}.parquet").to_pylist() for i in (1, 2))
    (exact,) = _defects(out, "exact_duplicate")
    for rid in exact["record_keys"]:
        a = [r for r in f1 if r["review_id"] == rid]
        b = [r for r in f2 if r["review_id"] == rid]
        assert len(a) == 1 and len(b) == 1 and a == b
    (dup,) = _defects(out, "duplicate_key")
    rid = dup["record_keys"][0]
    (new,) = [r for r in f1 if r["review_id"] == rid]
    (old,) = [r for r in f2 if r["review_id"] == rid]
    assert new["updated_at"] > old["updated_at"]
    state = {r["review_id"]: r for r in _state(out, 3)}
    assert state[rid]["comment"] == new["comment"] and state[rid]["rating"] == new["rating"]


def test_quality_defects_present(out, universe):
    rows = _rows(out, 4)
    ratings = [r["rating"] for r in universe["reviews"]]
    lo_def, hi_def = _defects(out, "invalid_value")[:2]
    by_id = {r["review_id"]: r for r in rows if r["review_id"] is not None}
    assert by_id[lo_def["record_keys"][0]]["rating"] < min(ratings)
    assert by_id[hi_def["record_keys"][0]]["rating"] > max(ratings)
    assert sum(r["review_id"] is None for r in rows) == 1
    (orphan,) = _defects(out, "orphan_fk")
    bookings = {b["booking_id"] for b in universe["bookings"]}
    assert by_id[orphan["record_keys"][0]]["booking_id"] not in bookings


def test_late_tombstone_recovery(out):
    before = {r["review_id"]: r for r in _state(out, 4)}
    after = {r["review_id"]: r for r in _state(out, 5)}
    rows = {r["review_id"]: r for r in _rows(out, 5)}
    (late,) = _defects(out, "late_record")
    for rid in late["record_keys"]:
        assert rows[rid]["updated_at"].replace(tzinfo=None).isoformat(sep=" ") < before[rid]["updated_at"]
        assert after[rid] == before[rid]
    (tomb,) = _defects(out, "tombstone")
    for rid in tomb["record_keys"]:
        assert rows[rid]["is_deleted"] and rid in before and rid not in after
    (rec,) = _defects(out, "recovery")
    for rid in rec["record_keys"]:
        assert rid in after and after[rid]["comment"] == rows[rid]["comment"]


def test_incompatible_batch(out):
    ratings = [r["rating"] for r in _rows(out, 6)]
    assert all(isinstance(r, str) for r in ratings) and "five" in ratings


def _valid(r, lo, hi, bookings):
    if r["review_id"] is None or r["booking_id"] not in bookings:
        return False
    try:
        rating = float(r["rating"])
    except ValueError:
        return False
    return lo <= rating <= hi


def test_replay_of_files_matches_expected_state(out, universe):
    """Independent reference upsert over the parsed files must reproduce every expected state."""
    ratings = [r["rating"] for r in universe["reviews"]]
    lo, hi = min(ratings), max(ratings)
    bookings = {b["booking_id"] for b in universe["bookings"]}
    state, tombstoned_at = {}, {}
    for n in range(1, 7):
        rows = [r for r in _rows(out, n) if _valid(r, lo, hi, bookings)]
        for r in sorted(rows, key=lambda r: r["updated_at"]):
            r = {**r, "rating": float(r["rating"]), "updated_at": r["updated_at"].replace(tzinfo=None),
                 "created_at": r["created_at"].replace(tzinfo=None)}
            rid = r["review_id"]
            current = state.get(rid, {}).get("updated_at") or tombstoned_at.get(rid)
            if current is not None and r["updated_at"] <= current:
                continue
            if r["is_deleted"]:
                state.pop(rid, None)
                tombstoned_at[rid] = r["updated_at"]
            else:
                state[rid] = r
        if n >= 4:
            for r in state.values():
                r.setdefault("helpful_votes", None)
        expected = sorted(canonical_json(r) for r in _state(out, n))
        assert sorted(canonical_json(r) for r in state.values()) == expected, n


def test_expected_state_keys_unique_and_counts(out):
    prev = 0
    for n, b in enumerate(out.manifest["batches"], 1):
        keys = [r["review_id"] for r in _state(out, n)]
        assert len(keys) == len(set(keys)) == b["expected_state"]["rows"]
        assert keys and None not in keys
        c = b["expected_changes"]
        assert len(keys) == prev + c["inserts"] - c["deletes"], n
        prev = len(keys)
    assert sum(d["record_count"] for d in _batch(out, 3)["defects"] if d["kind"] == "exact_duplicate") == (
        _batch(out, 3)["expected_changes"]["duplicate_rows"]
    )
    for n in (4, 6):
        invalid = sum(d["record_count"] for d in _batch(out, n)["defects"] if d["kind"] in
                      ("invalid_value", "null_required", "orphan_fk"))
        assert invalid == _batch(out, n)["expected_changes"]["invalid_rows"]


def test_referential_integrity_except_orphans(out, universe):
    orphans = {k for d in _defects(out, "orphan_fk") for k in d["record_keys"]}
    users = {u["user_id"] for u in universe["users"]}
    props = {p["property_id"] for p in universe["properties"]}
    bookings = {b["booking_id"] for b in universe["bookings"]}
    for path in _files(out):
        for r in _table(out, path).to_pylist():
            assert r["user_id"] in users and r["property_id"] in props
            if r["booking_id"] not in bookings:
                assert r["review_id"] in orphans and path.startswith("batch_004")


def test_deterministic_bytes(universe, cfg):
    a, b = generate_reviews(universe, cfg), generate_reviews(universe, cfg)
    assert a.data_files == b.data_files
    assert a.manifest_files == b.manifest_files


def test_write_output(out, cfg):
    info = write_output(out, cfg)
    assert info["files"] == len(out.data_files)
    assert os.path.exists(f"{cfg.staging_dir}/reviews/batch_006/reviews_006_02.parquet")
    assert os.path.exists(f"{cfg.manifest_dir}/reviews/expected_state_batch_006.jsonl")
