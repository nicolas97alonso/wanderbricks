import json
import os
import re
import shutil
import tempfile
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from wb_gen.feed import write_output
from wb_gen.azure_sql import ADDED_COLUMNS, SCHEMA, TABLES, generate_azure_sql


@pytest.fixture
def out(universe, cfg):
    return generate_azure_sql(universe, cfg)


def _states(out) -> dict:
    """batch name -> {(table, pk): row} from the expected state files."""
    files = dict(out.manifest_files)
    states = {}
    for b in out.manifest["batches"]:
        records = [json.loads(line) for line in files[b["expected_state"]["file"]].decode().splitlines()]
        keys = [(r["table"], r["pk"]) for r in records]
        assert len(keys) == len(set(keys)), b["batch"]
        states[b["batch"]] = {(r["table"], r["pk"]): r["row"] for r in records}
    return states


def _defects(out) -> dict:
    return {d["defect_id"]: d for b in out.manifest["batches"] for d in b["defects"]}


def _diff(before: dict, after: dict) -> dict:
    """Per-table inserts/updates/deletes between two states; columns added by an ALTER don't count as updates."""
    counts = {t: {"inserts": 0, "updates": 0, "deletes": 0} for t in TABLES}
    for k in after.keys() - before.keys():
        counts[k[0]]["inserts"] += 1
    for k in before.keys() - after.keys():
        counts[k[0]]["deletes"] += 1
    for k in after.keys() & before.keys():
        old, new = before[k], after[k]
        if any(new[c] != old[c] for c in old) or any(new[c] is not None for c in new.keys() - old.keys()):
            counts[k[0]]["updates"] += 1
    return counts


def _total(counts: dict) -> int:
    return sum(sum(c.values()) for c in counts.values())


def test_scripts_are_single_guarded_transactions(out):
    for path, content in out.data_files:
        m = re.fullmatch(r"batch_(\d{3})/azure_sql_(\d{3})_(\d{2})_[a-z_]+\.sql", path)
        assert m and m.group(1) == m.group(2), path
        text = content.decode("utf-8")
        assert text.count("BEGIN TRANSACTION;") == 1 and text.rstrip().endswith("COMMIT TRANSACTION;"), path
        assert "SET XACT_ABORT ON;" in text and "THROW" in text, path
        assert not re.search(r"^\s*GO\s*$", text, re.M), "GO is a client command, scripts must be single batches"
        assert f"VALUES (N'{m.group(2)}_{m.group(3)}', N'batch_{m.group(1)}')" in text, path


def test_deterministic(universe, cfg):
    a, b = generate_azure_sql(universe, cfg), generate_azure_sql(universe, cfg)
    assert a.data_files == b.data_files
    assert a.manifest_files == b.manifest_files


def test_counts_match_state_changes(out):
    states = _states(out)
    before = {}
    for b in out.manifest["batches"]:
        after = states[b["batch"]]
        assert _diff(before, after) == b["expected_changes"]["by_table"], b["batch"]
        assert b["row_count"] == _total(b["expected_changes"]["by_table"])
        assert b["expected_state"]["rows"] == len(after)
        before = after


def test_referential_integrity(out):
    for name, state in _states(out).items():
        for (table, _), row in state.items():
            if table == "bookings":
                assert ("users", row["user_id"]) in state, name
            if table == "booking_updates":
                assert ("bookings", row["booking_id"]) in state, name


def test_defects_present_in_state(out):
    states = _states(out)
    s3, s4, s5 = states["batch_003"], states["batch_004"], states["batch_005"]
    defects = _defects(out)
    by_kind = {}
    for d in defects.values():
        by_kind.setdefault(d["kind"], []).append(d)

    shared = by_kind["identical_timestamp"][0]["record_keys"]
    assert len({s3[(k["table"], k["pk"])]["updated_at"] for k in shared}) == 1 and len(shared) >= 10

    for d in by_kind["duplicate_key"]:
        a, b = (s3[(k["table"], k["pk"])] for k in d["record_keys"])
        assert a["user_id"] != b["user_id"] and a["email"].lower() == b["email"].lower()

    for d in by_kind["invalid_value"]:
        for k in d["record_keys"]:
            bad, fixed = s4[("bookings", k["pk"])], s5[("bookings", k["pk"])]
            assert (bad["check_out"] < bad["check_in"]) or bad["guests_count"] == 0 or Decimal(bad["total_amount"]) < 0
            assert fixed["check_out"] >= fixed["check_in"] and fixed["guests_count"] > 0 and Decimal(fixed["total_amount"]) >= 0
    assert all(set(ADDED_COLUMNS) <= set(r) for (t, _), r in s4.items() if t == "bookings")

    max_before = max(r["updated_at"] for (t, _), r in s4.items() if t == "bookings")
    for k in by_kind["late_record"][0]["record_keys"]:
        assert s5[(k["table"], k["pk"])]["updated_at"] < max_before

    deleted = [(k["table"], k["pk"]) for k in by_kind["hard_delete"][0]["record_keys"]]
    assert all(k in s4 and k not in s5 for k in deleted)


def test_sql_escapes_quotes_and_hides_personal_values(universe, out):
    sql = b"".join(c for _, c in out.data_files).decode()
    assert "N'Guest''s travel plans changed'" in sql
    assert not any(u["email"] in sql for u in universe["users"])


def test_write_output(out, cfg):
    write_output(out, cfg)
    for path, content in out.data_files:
        assert Path(f"{cfg.staging_dir}/azure_sql/{path}").read_bytes() == content
    assert Path(f"{cfg.manifest_dir}/azure_sql/manifest.json").exists()


# Real-server test. Needs a throwaway SQL Server you started yourself (never Azure) and pymssql:
#   WB_TEST_MSSQL=127.0.0.1:14330 WB_TEST_MSSQL_PASSWORD=<sa password> uv run pytest tests/test_azure_sql.py
MSSQL = os.environ.get("WB_TEST_MSSQL")
PKS = {"users": "user_id", "bookings": "booking_id", "booking_updates": "booking_update_id"}


@pytest.mark.skipif(not MSSQL, reason="set WB_TEST_MSSQL=host:port and WB_TEST_MSSQL_PASSWORD to run against a local SQL Server")
def test_scripts_apply_on_real_sql_server(out):
    pymssql = pytest.importorskip("pymssql")
    host, port = MSSQL.split(":")

    def connect(db="master"):
        return pymssql.connect(server=host, port=port, user="sa", password=os.environ["WB_TEST_MSSQL_PASSWORD"],
                               database=db, autocommit=True, login_timeout=30)

    def norm(v):
        if isinstance(v, datetime):
            return v.isoformat(sep=" ")
        if isinstance(v, date):
            return v.isoformat()
        return str(v) if isinstance(v, Decimal) else v

    def dump(conn) -> dict:
        state, cur = {}, conn.cursor(as_dict=True)
        for t in TABLES:
            cur.execute(f"SELECT * FROM {SCHEMA}.{t}")
            for r in cur.fetchall():
                row = {c: norm(v) for c, v in r.items()}
                state[(t, row[PKS[t]])] = row
        return state

    def apply(conn, path):
        conn.cursor().execute(Path(scripts[path]).read_text(encoding="utf-8"))

    def refused(conn, path) -> str:
        with pytest.raises(Exception) as err:
            apply(conn, path)
        return str(err.value)

    tmp = tempfile.mkdtemp(prefix="wbsql")
    scripts = {}
    for path, content in out.data_files:
        p = Path(tmp, path)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(content)
        scripts[path] = str(p)

    dbs = ("wb_test_main", "wb_test_order")
    master = connect()
    try:
        for db in dbs:
            master.cursor().execute(f"IF DB_ID('{db}') IS NOT NULL DROP DATABASE {db}; CREATE DATABASE {db}")
        conn = connect(dbs[0])
        expected, before = _states(out), {}
        for b in out.manifest["batches"]:
            batch_counts = {t: {"inserts": 0, "updates": 0, "deletes": 0} for t in TABLES}
            for f in b["files"]:
                apply(conn, f["path"])
                after = dump(conn)
                delta = _diff(before, after)
                assert _total(delta) == f["rows"], f["path"]
                for t in TABLES:
                    for k, v in delta[t].items():
                        batch_counts[t][k] += v
                assert re.search(r"already (applied|exists)", refused(conn, f["path"]))
                assert dump(conn) == after
                before = after
            assert batch_counts == b["expected_changes"]["by_table"], b["batch"]
            assert before == expected[b["batch"]], b["batch"]

        files = [f["path"] for b in out.manifest["batches"] for f in b["files"]]
        conn2 = connect(dbs[1])
        assert "apply 001_01 first" in refused(conn2, files[1])
        apply(conn2, files[0])
        apply(conn2, files[1])
        assert "needs script 002_01 applied first" in refused(conn2, files[3])
        assert dump(conn2) == expected["batch_001"]
    finally:
        for db in dbs:
            master.cursor().execute(f"IF DB_ID('{db}') IS NOT NULL BEGIN ALTER DATABASE {db} SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE {db}; END")
        master.close()
        shutil.rmtree(tmp, ignore_errors=True)
