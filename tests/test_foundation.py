import json
import os

import pytest
from fixtures import make_universe

from wb_gen.config import GenConfig
from wb_gen.contracts import SOURCE_TABLES, check_columns
from wb_gen.feed import FeedBuilder, write_output
from wb_gen.universe import assign_windows, delivery_time, simulation_anchor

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


def test_fixture_matches_contract_columns(universe):
    for table, cols in SOURCE_TABLES.items():
        assert set(universe[table][0]) == set(cols), table


def test_check_columns_reports_missing_and_wrong_type():
    actual = dict(SOURCE_TABLES["payments"])
    del actual["status"]
    actual["amount"] = "double"
    problems = check_columns("payments", actual)
    assert any("status: missing" in p for p in problems)
    assert any("amount: type double" in p for p in problems)


def test_config_rejects_bad_run_id():
    with pytest.raises(ValueError):
        GenConfig(run_id="Bad Run")


def test_rng_ignores_run_id():
    a = GenConfig(run_id="run_a").rng("payments").random()
    b = GenConfig(run_id="run_b").rng("payments").random()
    assert a == b


def test_windows_parents_never_later_than_children(universe):
    w = assign_windows(universe)
    assert set(w.booking.values()) == {1, 2}
    for b in universe["bookings"]:
        assert w.user[b["user_id"]] <= w.booking[b["booking_id"]]
        assert w.property[b["property_id"]] <= w.booking[b["booking_id"]]


def test_delivery_after_all_data(universe):
    anchor = simulation_anchor(universe)
    assert all(b["updated_at"] < anchor for b in universe["bookings"])
    assert delivery_time(universe, 2) > delivery_time(universe, 1)


def test_feed_builder_write_and_refuse_overwrite(cfg):
    fb = FeedBuilder("things", "THG", cfg, CONTRACT)
    b1 = fb.batch(1, "initial")
    b1.add_file("things_001.csv", b"x_id\n1\n", rows=1)
    assert b1.add_defect("dup", "d", [1], "dedupe") == "THG-001-01"
    b1.set_expected_state([{"x_id": 1}], ["x_id"])
    out = fb.build()
    write_output(out, cfg)
    assert os.path.exists(f"{cfg.staging_dir}/things/batch_001/things_001.csv")
    manifest = json.load(open(f"{cfg.manifest_dir}/things/manifest.json"))
    assert manifest["batches"][0]["expected_state"]["rows"] == 1
    with pytest.raises(FileExistsError):
        write_output(out, cfg)


def test_batches_must_be_consecutive(cfg):
    fb = FeedBuilder("things", "THG", cfg, CONTRACT)
    fb.batch(1, "a")
    with pytest.raises(ValueError):
        fb.batch(3, "c")


def test_fixture_is_deterministic():
    assert make_universe() == make_universe()
