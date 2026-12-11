import os

import pytest

from wb_gen.feed import FeedBuilder, write_output
from wb_gen.release import release_batch, reset_run, status
from wb_gen.validate import validate_run

CONTRACT = {
    "source_system": "test",
    "file_format": "csv",
    "delivery": "incremental",
    "grain": "one row per x",
    "keys": ["x_id"],
    "ordering": "none",
    "timestamp_semantics": "UTC",
    "delete_semantics": "none",
}


@pytest.fixture
def staged(cfg):
    fb = FeedBuilder("things", "THG", cfg, CONTRACT)
    for n in (1, 2):
        b = fb.batch(n, f"batch {n}")
        b.add_file(f"things_00{n}_01.csv", f"x_id,note\n{n},\"a, b\"\n".encode(), rows=1)
        b.set_expected_state([{"x_id": i} for i in range(1, n + 1)], ["x_id"])
    write_output(fb.build(), cfg)
    return cfg


def failures(cfg):
    return [f for f in validate_run(cfg) if f["status"] != "OK"]


def test_release_in_order_once(staged):
    with pytest.raises(RuntimeError, match="first"):
        release_batch(staged, "things", 2)
    release_batch(staged, "things", 1)
    with pytest.raises(FileExistsError):
        release_batch(staged, "things", 1)
    release_batch(staged, "things", 2)
    assert os.path.exists(f"{staged.inbox_dir}/things/batch_002/things_002_01.csv")
    assert status(staged)[0]["next"] == "-"
    assert failures(staged) == []


def test_dry_run_copies_nothing(staged):
    release_batch(staged, "things", 1, dry_run=True)
    assert not os.path.exists(f"{staged.inbox_dir}/things")


def test_tampered_staging_refused_and_detected(staged):
    path = f"{staged.staging_dir}/things/batch_001/things_001_01.csv"
    with open(path, "ab") as fh:
        fh.write(b"9,x\n")
    with pytest.raises(RuntimeError, match="hash"):
        release_batch(staged, "things", 1)
    checks = {f["check"] for f in failures(staged)}
    assert {"sha256", "row_count"} <= checks


def test_unlisted_file_detected(staged):
    open(f"{staged.staging_dir}/things/batch_001/stray.csv", "w").write("x\n")
    assert any(f["check"] == "no_unlisted_files" for f in failures(staged))


def test_postgresql_not_releasable(staged):
    with pytest.raises(ValueError):
        release_batch(staged, "postgresql", 1)


def test_reset_requires_exact_confirmation(staged):
    release_batch(staged, "things", 1)
    with pytest.raises(PermissionError):
        reset_run(staged, "yes")
    removed = reset_run(staged, f"RESET {staged.run_id}")
    assert len(removed) == 3
    assert not os.path.exists(staged.staging_dir)
    assert os.path.exists(staged.source_root)
