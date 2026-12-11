import csv
import io
import json
import os
from datetime import datetime
from decimal import Decimal, InvalidOperation

import pytest
from wb_gen.common import fmt_ts
from wb_gen.csv_feeds import generate_destinations, generate_payments
from wb_gen.feed import write_output
from wb_gen.universe import assign_windows, delivery_time

NULLS = {"", "NULL", "\\N"}


def _rows(content: bytes) -> list[dict]:
    return list(csv.DictReader(io.StringIO(content.decode("utf-8"), newline="")))


def _batch_files(out, n):
    return {p.split("/")[1]: c for p, c in out.data_files if p.startswith(f"batch_{n:03d}/")}


def _batch_rows(out, n):
    return [r for c in _batch_files(out, n).values() for r in _rows(c)]


def _state(out, n):
    files = dict(out.manifest_files)
    return [json.loads(line) for line in files[f"expected_state_batch_{n:03d}.jsonl"].decode().splitlines()]


def _defects(out, kind):
    return [d for b in out.manifest["batches"] for d in b["defects"] if d["kind"] == kind]


@pytest.fixture
def universe_with_spare_destinations(universe):
    """Adds destinations no sampled property references, so 002 additions and 005 deletes are exercised."""
    extra = [
        {**universe["destinations"][0], "destination_id": i, "destination": f"Spare {i}", "description": f"Spare, {i}"}
        for i in range(11, 19)
    ]
    return {**universe, "destinations": universe["destinations"] + extra}


@pytest.fixture(params=["payments", "destinations"])
def out(request, universe_with_spare_destinations, cfg):
    gen = generate_payments if request.param == "payments" else generate_destinations
    return gen(universe_with_spare_destinations, cfg)


def test_files_parse_and_counts_match_manifest(out):
    files = dict(out.data_files)
    for b in out.manifest["batches"]:
        assert b["file_count"] >= 2
        for f in b["files"]:
            content = files[f["path"]]
            rows = list(csv.reader(io.StringIO(content.decode("utf-8"), newline="")))
            assert rows[0] == b["schema"].get("columns_by_file", {}).get(f["name"], [c for c, _ in b["schema"]["columns"]])
            assert f["rows"] == len(rows) - 1
            assert all(len(r) == len(rows[0]) for r in rows)
            assert f["bytes"] == len(content)
            assert f["name"].startswith(f"{out.feed}_{b['batch'][-3:]}_")


def test_expected_state_keys_unique_and_counts_consistent(out):
    key = out.manifest["contract"]["keys"][0]
    size = 0
    for n, b in enumerate(out.manifest["batches"], 1):
        state = _state(out, n)
        keys = [r[key] for r in state]
        assert len(keys) == len(set(keys)) == b["expected_state"]["rows"]
        size += b["expected_changes"]["inserts"] - b["expected_changes"]["deletes"]
        assert size == len(state)


def test_deterministic(universe_with_spare_destinations, cfg):
    for gen in (generate_payments, generate_destinations):
        a, b = gen(universe_with_spare_destinations, cfg), gen(universe_with_spare_destinations, cfg)
        assert a.data_files == b.data_files
        assert a.manifest_files == b.manifest_files


def test_write_output(out, cfg):
    info = write_output(out, cfg)
    assert info["files"] == len(out.data_files)
    assert os.path.exists(f"{cfg.manifest_dir}/{out.feed}/manifest.json")
    for rel, content in out.data_files:
        with open(f"{cfg.staging_dir}/{out.feed}/{rel}", "rb") as fh:
            assert fh.read() == content
    with pytest.raises(FileExistsError):
        write_output(out, cfg)


# ---------------------------------------------------------------- payments


@pytest.fixture
def pay(universe, cfg):
    return generate_payments(universe, cfg)


def _valid_amount(v):
    try:
        return Decimal(v) >= 0
    except InvalidOperation:
        return False


def test_payments_windows_and_clean_baseline(pay, universe):
    win = assign_windows(universe)
    b1, b2 = _batch_rows(pay, 1), _batch_rows(pay, 2)
    assert {win.booking[int(r["booking_id"])] for r in b1} == {1}
    assert {win.booking[int(r["booking_id"])] for r in b2} == {2}
    assert not pay.manifest["batches"][0]["defects"]
    for r in b1:
        assert _valid_amount(r["amount"])
        datetime.strptime(r["payment_date"], "%Y-%m-%d %H:%M:%S")
        assert "," in r["statement_descriptor"] and '"' in r["statement_descriptor"]
    raw = b"".join(_batch_files(pay, 1).values()).decode()
    assert '""' in raw  # RFC4180 doubled quotes
    assert len({r["payment_id"] for r in b1 + b2}) == len(b1) + len(b2)


def test_payments_batch_003_duplicates(pay):
    exact = _defects(pay, "exact_duplicate")[0]
    rows = _rows(_batch_files(pay, 3)[exact["file"]])
    for k in exact["record_keys"]:
        dup = [r for r in rows if r["payment_id"] == str(k)]
        assert len(dup) == 2 and dup[0] == dup[1]
    redelivered = _defects(pay, "duplicate_key")[0]
    b1 = {r["payment_id"]: r for r in _batch_rows(pay, 1)}
    for r in _rows(_batch_files(pay, 3)[redelivered["file"]]):
        assert r == b1[r["payment_id"]]
    assert redelivered["file"] not in _batch_files(pay, 1)
    changes = pay.manifest["batches"][2]["expected_changes"]
    assert changes["duplicate_rows"] == exact["record_count"] + redelivered["record_count"]
    assert changes["updates"] == len({r["payment_id"] for r in _batch_rows(pay, 3)}) - redelivered["record_count"]


def test_payments_batch_004_defects_present(pay, universe):
    b = pay.manifest["batches"][3]
    files = _batch_files(pay, 4)
    headers = {name: next(csv.reader(io.StringIO(c.decode()))) for name, c in files.items()}
    assert len({tuple(h) for h in headers.values()}) == 2
    assert all("currency" in h for h in headers.values())
    by_id = {r["payment_id"]: r for r in _batch_rows(pay, 4)}
    bookings = {str(x["booking_id"]) for x in universe["bookings"]}
    found = {d["description"]: [by_id[str(k)] for k in d["record_keys"]] for d in b["defects"] if d["record_keys"]}
    for d in b["defects"]:
        rows = found.get(d["description"], [])
        if d["kind"] == "invalid_value":
            assert all(not _valid_amount(r["amount"]) for r in rows)
        if d["kind"] == "null_required" and "amount" in d["description"]:
            assert all(r["amount"] == "" for r in rows)
        if d["kind"] == "null_required" and "booking_id" in d["description"]:
            assert sorted(r["booking_id"] for r in rows) == sorted(NULLS)
        if d["kind"] == "orphan_fk":
            assert all(r["booking_id"] not in bookings for r in rows)
        if d["kind"] == "inconsistent_format" and "payment_date" in d["description"]:
            assert all(":" in r["payment_date"] and ("T" in r["payment_date"] or "/" in r["payment_date"]) for r in rows)
    assert any(r["amount"] and "," in r["amount"] for r in by_id.values())
    assert {r["currency"] for r in by_id.values()} >= {"NULL", "\\N", "USD"}


def test_payments_expected_state(pay, universe):
    bookings = {x["booking_id"] for x in universe["bookings"]}
    invalid = {k for d in pay.manifest["batches"][3]["defects"]
               if d["kind"] in ("invalid_value", "null_required", "orphan_fk") for k in d["record_keys"]}
    s3 = {r["payment_id"]: r for r in _state(pay, 3)}
    s4 = {r["payment_id"]: r for r in _state(pay, 4)}
    s5 = {r["payment_id"]: r for r in _state(pay, 5)}
    for k in invalid:  # quarantined in 004, recovered in 005
        assert {c: v for c, v in s4[k].items() if c != "currency"} == s3[k]
        assert s5[k]["last_modified_at"] > s4[k]["last_modified_at"]
    assert len(s5) == len(universe["payments"])
    for r in s5.values():
        assert r["booking_id"] in bookings and Decimal(r["amount"]) >= 0
    # The current version of every payment was delivered verbatim in some batch.
    delivered = {(int(r["payment_id"]), r["last_modified_at"], r["status"]) for n in range(1, 6) for r in _batch_rows(pay, n)}
    for k, r in s5.items():
        assert (k, r["last_modified_at"], r["status"]) in delivered
    late = _defects(pay, "late_record")[0]
    first = fmt_ts(delivery_time(universe, 1))
    for r in _batch_rows(pay, 5):
        if int(r["payment_id"]) in late["record_keys"]:
            assert r["payment_date"] < first and r["last_modified_at"] < first
            assert int(r["payment_id"]) not in s4


def test_payments_referential_integrity(pay, universe):
    bookings = {str(x["booking_id"]) for x in universe["bookings"]}
    allowed = {k for d in _defects(pay, "orphan_fk") + _defects(pay, "null_required") for k in d["record_keys"]}
    for n in range(1, 6):
        for r in _batch_rows(pay, n):
            assert r["booking_id"] in bookings or (n == 4 and int(r["payment_id"]) in allowed)


def test_payments_update_timestamps_between_deliveries(pay, universe):
    for n in (3, 4):
        lo, hi = fmt_ts(delivery_time(universe, n - 1)), fmt_ts(delivery_time(universe, n))
        redelivered = set(map(str, _defects(pay, "duplicate_key")[0]["record_keys"]))
        for r in _batch_rows(pay, n):
            if r["payment_id"] not in redelivered:
                assert lo < r["last_modified_at"] < hi


# ---------------------------------------------------------------- destinations


@pytest.fixture
def dst(universe_with_spare_destinations, cfg):
    return generate_destinations(universe_with_spare_destinations, cfg)


def test_destinations_snapshots(dst, universe_with_spare_destinations):
    u = universe_with_spare_destinations
    referenced = {p["destination_id"] for p in u["properties"]}
    all_ids = {d["destination_id"] for d in u["destinations"]}
    s1, s2, s5 = ({r["destination_id"] for r in _state(dst, n)} for n in (1, 2, 5))
    assert s1 < s2 == all_ids
    assert referenced <= s5
    deleted = _defects(dst, "snapshot_delete")[0]["record_keys"]
    assert deleted and set(deleted) == all_ids - s5 and not set(deleted) & referenced
    assert {int(r["destination_id"]) for r in _batch_rows(dst, 5)} == s5
    for n in range(1, 6):
        assert referenced <= {r["destination_id"] for r in _state(dst, n)}
        assert {int(r["destination_id"]) for r in _batch_rows(dst, n)} == {r["destination_id"] for r in _state(dst, n)}


def test_destinations_without_unreferenced_rows(universe, cfg):
    out = generate_destinations(universe, cfg)
    assert not _defects(out, "snapshot_delete")
    assert out.manifest["batches"][4]["expected_changes"]["deletes"] == 0


def test_destinations_batch_003_duplicates(dst):
    rows = _batch_rows(dst, 3)
    exact = _defects(dst, "exact_duplicate")[0]["record_keys"][0]
    conflict = _defects(dst, "duplicate_key")[0]["record_keys"][0]
    e = [r for r in rows if r["destination_id"] == str(exact)]
    c = [r for r in rows if r["destination_id"] == str(conflict)]
    assert len(e) == 2 and e[0] == e[1]
    assert len(c) == 2 and c[0]["description"] != c[1]["description"]
    prev = {r["destination_id"]: r for r in _state(dst, 2)}
    cur = {r["destination_id"]: r for r in _state(dst, 3)}
    assert cur[conflict] == prev[conflict]
    assert dst.manifest["batches"][2]["expected_changes"]["updates"] >= 1


def test_destinations_batch_004_defects(dst, universe_with_spare_destinations):
    countries = {c["country"] for c in universe_with_spare_destinations["countries"]}
    by_id = {int(r["destination_id"]): r for r in _batch_rows(dst, 4)}
    state = {r["destination_id"]: r for r in _state(dst, 4)}
    prev = {r["destination_id"]: r for r in _state(dst, 3)}
    null_name = _defects(dst, "null_required")[0]["record_keys"][0]
    assert by_id[null_name]["destination"] == ""
    assert state[null_name]["destination"] == prev[null_name]["destination"] is not None
    for d in _defects(dst, "inconsistent_format"):
        k = d["record_keys"][0]
        assert by_id[k]["country"] not in countries
        assert by_id[k]["country"].lower() == state[k]["country"].lower() and state[k]["country"] in countries
    ml = _defects(dst, "multiline_value")[0]
    assert "\n" in by_id[ml["record_keys"][0]]["description"]
    assert b"\n" in _batch_files(dst, 4)[ml["file"]].split(b"\n", 1)[1]
    assert "\n" in state[ml["record_keys"][0]]["description"]
    s5 = {r["destination_id"]: r for r in _state(dst, 5)}
    assert s5[null_name]["destination"] == prev[null_name]["destination"]
    assert s5[null_name]["country_code"] is not None
