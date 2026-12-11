import json
import os
import re
import shutil
import subprocess
import tempfile
from decimal import Decimal
from pathlib import Path

import pytest

from wb_gen.feed import write_output
from wb_gen.postgres import ADDED_COLUMNS, SCHEMA, TABLES, generate_postgres


@pytest.fixture
def out(universe, cfg):
    return generate_postgres(universe, cfg)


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
        m = re.fullmatch(r"batch_(\d{3})/postgresql_(\d{3})_(\d{2})_[a-z_]+\.sql", path)
        assert m and m.group(1) == m.group(2), path
        text = content.decode("utf-8")
        assert text.count("BEGIN;") == 1 and text.rstrip().endswith("COMMIT;"), path
        assert "RAISE EXCEPTION" in text, path
        assert f"VALUES ('{m.group(2)}_{m.group(3)}', 'batch_{m.group(1)}')" in text, path


def test_deterministic(universe, cfg):
    a, b = generate_postgres(universe, cfg), generate_postgres(universe, cfg)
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
    assert "'Guest''s travel plans changed'" in sql
    assert not any(u["email"] in sql for u in universe["users"])


def test_write_output(out, cfg):
    write_output(out, cfg)
    for path, content in out.data_files:
        assert Path(f"{cfg.staging_dir}/postgresql/{path}").read_bytes() == content
    assert Path(f"{cfg.manifest_dir}/postgresql/manifest.json").exists()


def _pg_bin() -> Path | None:
    try:
        prefix = subprocess.run(["brew", "--prefix", "postgresql@17"], capture_output=True, text=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError):
        return None
    bin_dir = Path(prefix.strip()) / "bin"
    return bin_dir if all((bin_dir / b).exists() for b in ("initdb", "pg_ctl", "psql")) else None


PG_BIN = _pg_bin()
PORT = "54329"
TS = re.compile(r"^(\d{4}-\d\d-\d\d)T(\d\d:\d\d:\d\d(?:\.\d+)?)\+00:00$")


@pytest.mark.skipif(PG_BIN is None, reason="postgresql@17 binaries not found (brew install postgresql@17)")
def test_scripts_apply_on_real_postgres(out):
    # Short tempdir: the unix socket path must stay under ~104 bytes on macOS.
    tmp = tempfile.mkdtemp(prefix="wbpg")
    env = {**os.environ, "PGHOST": tmp, "PGPORT": PORT, "PGUSER": "postgres", "PGTZ": "UTC"}
    data = f"{tmp}/data"
    started = False

    def run(*args, check=True):
        return subprocess.run([str(PG_BIN / args[0]), *args[1:]], env=env, capture_output=True, text=True, check=check)

    def psql(db, *args, check=True):
        return run("psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-d", db, *args, check=check)

    def dump(db) -> dict:
        state = {}
        for t in TABLES:
            res = psql(db, "-At", "-c", f"SELECT row_to_json(x) FROM {SCHEMA}.{t} x")
            for line in res.stdout.splitlines():
                row = json.loads(line, parse_float=Decimal)
                row = {c: str(v) if isinstance(v, Decimal) else TS.sub(r"\1 \2", v) if isinstance(v, str) else v
                       for c, v in row.items()}
                pk = row[{"users": "user_id", "bookings": "booking_id", "booking_updates": "booking_update_id"}[t]]
                state[(t, pk)] = row
        return state

    try:
        run("initdb", "-D", data, "-U", "postgres", "-A", "trust", "-E", "UTF8", "--no-locale")
        run("pg_ctl", "-D", data, "-l", f"{tmp}/server.log", "-w", "-o", f"-p {PORT} -k {tmp} -c listen_addresses=''", "start")
        started = True
        for db in ("wb", "wb_order"):
            psql("postgres", "-c", f"CREATE DATABASE {db}")
        scripts = {}
        for path, content in out.data_files:
            p = Path(tmp, "scripts", path)
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(content)
            scripts[path] = str(p)

        expected = _states(out)
        before = {}
        for b in out.manifest["batches"]:
            batch_counts = {t: {"inserts": 0, "updates": 0, "deletes": 0} for t in TABLES}
            for f in b["files"]:
                psql("wb", "-f", scripts[f["path"]])
                after = dump("wb")
                delta = _diff(before, after)
                assert _total(delta) == f["rows"], f["path"]
                for t in TABLES:
                    for k, v in delta[t].items():
                        batch_counts[t][k] += v
                again = psql("wb", "-f", scripts[f["path"]], check=False)
                assert again.returncode != 0 and re.search(r"already (applied|exists)", again.stderr), again.stderr
                assert dump("wb") == after
                before = after
            assert batch_counts == b["expected_changes"]["by_table"], b["batch"]
            assert before == expected[b["batch"]], b["batch"]

        files = [f["path"] for b in out.manifest["batches"] for f in b["files"]]
        early = psql("wb_order", "-f", scripts[files[1]], check=False)
        assert early.returncode != 0 and "apply 001_01 first" in early.stderr, early.stderr
        psql("wb_order", "-f", scripts[files[0]])
        psql("wb_order", "-f", scripts[files[1]])
        skipped = psql("wb_order", "-f", scripts[files[3]], check=False)
        assert skipped.returncode != 0 and "needs script 002_01 applied first" in skipped.stderr, skipped.stderr
        assert dump("wb_order") == expected["batch_001"]
    finally:
        if started:
            run("pg_ctl", "-D", data, "-m", "fast", "-w", "stop", check=False)
        shutil.rmtree(tmp, ignore_errors=True)
