import json
import os

import pytest
from wb_gen.feed import write_output
from wb_gen.universe import assign_windows
from wb_gen.web_events import generate_clickstream, generate_page_views

FEEDS = {"clickstream": (generate_clickstream, "event_id"), "page_views": (generate_page_views, "event_id")}


@pytest.fixture(params=sorted(FEEDS))
def out(request, universe, cfg):
    return FEEDS[request.param][0](universe, cfg)


def key_name(out):
    return FEEDS[out.feed][1]


def files(out, batch):
    return {path.split("/")[1]: data for path, data in out.data_files if path.startswith(f"batch_{batch:03d}/")}


def parse(data):
    """(parsed lines, unparseable line texts)."""
    good, bad = [], []
    for line in data.decode().splitlines():
        try:
            good.append(json.loads(line))
        except ValueError:
            bad.append(line)
    return good, bad


def defects(out, batch, kind=None):
    ds = out.manifest["batches"][batch - 1]["defects"]
    return [d for d in ds if kind is None or d["kind"] == kind]


def state(out, batch):
    name = out.manifest["batches"][batch - 1]["expected_state"]["file"]
    data = dict(out.manifest_files)[name]
    return [json.loads(line) for line in data.decode().splitlines()]


def changes(out, batch):
    return out.manifest["batches"][batch - 1]["expected_changes"]


def test_files_parse_and_row_counts_match(out):
    for b in out.manifest["batches"]:
        n = int(b["batch"][-3:])
        malformed = {d["file"]: d["record_count"] for d in defects(out, n, "malformed_record")}
        data = files(out, n)
        for f in b["files"]:
            assert f["name"].endswith(".ndjson") and not f["name"].startswith(("_", "."))
            good, bad = parse(data[f["name"]])
            assert len(bad) == malformed.get(f["name"], 0), f["name"]
            assert f["rows"] == len(good) + len(bad) == len([x for x in data[f["name"]].splitlines() if x])
        assert len(b["files"]) >= 2


def test_expected_state_matches_independent_replay(out):
    """Replay the files: valid = parses and timestamp is a string; first copy per key wins."""
    k, seen = key_name(out), {}
    for n in range(1, 6):
        lines = []
        for name in sorted(files(out, n)):
            lines += parse(files(out, n)[name])[0]
        valid = [r for r in lines if isinstance(r["timestamp"], str)]
        new = 0
        for r in valid:
            key = r[k]
            if key not in seen:
                seen[key], new = r, new + 1
        ch, st = changes(out, n), state(out, n)
        keys = [s[k] for s in st]
        assert len(keys) == len(set(keys))
        assert set(keys) == set(seen)
        assert ch["valid_lines"] == len(valid)
        assert ch["new_events"] == new
        assert ch["duplicate_lines"] == len(valid) - new
        assert ch["raw_lines"] == ch["valid_lines"] + ch["malformed_lines"] + ch["incompatible_lines"]
        assert ch["state_rows"] == len(st) == out.manifest["batches"][n - 1]["expected_state"]["rows"]
        if n > 1:
            assert ch["state_rows"] == changes(out, n - 1)["state_rows"] + ch["new_events"]
        if out.feed == "clickstream":
            recs = list(seen.values())
            card = ch["cardinalities_after_explode"]
            assert card["impressions_explode"] == sum(len(r["impressions"] or []) for r in recs)
            assert card["impressions_explode_outer"] == sum(max(1, len(r["impressions"] or [])) for r in recs)
            assert card["filter_values_flatten_explode"] == sum(len(g) for r in recs for g in r["filters"])
            assert card["experiments_map_explode"] == sum(len(r.get("experiments") or {}) for r in recs)
            assert card["naive_impressions_x_filter_groups"] == sum(
                len(r["impressions"] or []) * len(r["filters"]) for r in recs)
        else:
            recs = list(seen.values())
            assert ch["cardinalities_after_explode"]["breadcrumbs_explode"] == sum(
                len(r["page"]["breadcrumbs"] or []) for r in recs)


def test_redelivery_duplicates(out):
    k = key_name(out)
    earlier = {}
    for n in (1, 2):
        for data in files(out, n).values():
            for line in data.decode().splitlines():
                earlier[json.loads(line)[k]] = line
    f3 = files(out, 3)
    exact = defects(out, 3, "exact_duplicate")[0]
    lines1 = {json.loads(x)[k]: x for x in f3[exact["file"]].decode().splitlines()}
    for key in exact["record_keys"]:
        assert lines1[key] == earlier[key]
    resent, double = defects(out, 3, "duplicate_key")
    lines2 = {json.loads(x)[k]: json.loads(x) for x in f3[resent["file"]].decode().splitlines()}
    for key in resent["record_keys"]:
        old = json.loads(earlier[key])
        assert lines2[key]["sent_at"] != old["sent_at"]
        assert {**lines2[key], "sent_at": None} == {**old, "sent_at": None}
    for key in double["record_keys"]:
        copies = [json.loads(x) for data in f3.values() for x in data.decode().splitlines() if json.loads(x)[k] == key]
        assert len(copies) == 2 and copies[0]["sent_at"] != copies[1]["sent_at"]
    assert changes(out, 3)["new_events"] == 0


def test_batch_004_defects_present(out):
    k = key_name(out)
    f4 = files(out, 4)
    by_key = {}
    for data in f4.values():
        for r in parse(data)[0]:
            by_key[r[k]] = r
    assert all(r["schema_version"] == 2 for r in by_key.values())
    for d in defects(out, 4, "type_change_incompatible"):
        assert all(isinstance(by_key[key]["timestamp"], dict) for key in d["record_keys"])
    malformed = defects(out, 4, "malformed_record")[0]
    assert all(key not in by_key for key in malformed["record_keys"])
    bad = parse(f4[malformed["file"]])[1]
    # The key is the first field, so it survives truncation and the line can be traced to its recovery in 005.
    assert sorted(json.dumps(key) for key in malformed["record_keys"]) == sorted(
        line.split(",")[0].split(":", 1)[1] for line in bad)
    if out.feed == "clickstream":
        assert all("consent" in r and "os" in (r["metadata"] or {"os": 1}) for r in by_key.values())
        user_str, price_str = defects(out, 4, "type_change_compatible")
        assert all(isinstance(by_key[key]["user_id"], str) for key in user_str["record_keys"])
        assert all(any(isinstance(i["list_price"], str) for i in by_key[key]["impressions"])
                   for key in price_str["record_keys"])
        referrer, experiments = defects(out, 4, "missing_field")
        assert all("referrer" not in by_key[key]["metadata"] for key in referrer["record_keys"])
        assert all("experiments" not in by_key[key] for key in experiments["record_keys"])
        for key in defects(out, 4, "null_vs_empty_array")[0]["record_keys"]:
            assert by_key[key]["impressions"] is None
        for key in defects(out, 4, "invalid_inner_json")[0]["record_keys"]:
            with pytest.raises(ValueError):
                json.loads(by_key[key]["client_hints_json"])
        st = {s["event_id"]: s for s in state(out, 4)}
        assert sum(not s["client_hints_valid"] for s in st.values()) == len(
            defects(out, 4, "invalid_inner_json")[0]["record_keys"])
        assert all(isinstance(st[key]["user_id"], int) for key in user_str["record_keys"])
    else:
        assert all("consent_given" in r and "lang" in r["page"] for r in by_key.values())
        d = defects(out, 4, "type_change_compatible")[0]
        assert all(isinstance(by_key[key]["property_id"], str) for key in d["record_keys"])
        assert all("device_type" not in by_key[key] for key in defects(out, 4, "missing_field")[0]["record_keys"])
        assert all(by_key[key]["page"]["breadcrumbs"] is None
                   for key in defects(out, 4, "null_vs_empty_array")[0]["record_keys"])


def test_batch_005_late_out_of_order_and_recovery(out):
    k = key_name(out)
    f5 = files(out, 5)
    max_seen = changes(out, 5)["max_event_time_through_004"]
    late = defects(out, 5, "late_record")[0]
    late_lines = {r[k]: r for r in parse(f5[late["file"]])[0]}
    assert set(late["record_keys"]) == set(late_lines)
    assert all(r["timestamp"] < max_seen and r["schema_version"] == 1 for r in late_lines.values())
    times = [r["timestamp"] for r in parse(f5[late["file"]])[0]]
    assert times != sorted(times)
    assert defects(out, 5, "out_of_order")
    recovery = defects(out, 5, "recovery")[0]
    assert recovery["record_keys"] == defects(out, 4, "malformed_record")[0]["record_keys"]
    recovered = {r[k] for r in parse(f5[recovery["file"]])[0]}
    assert recovered == set(recovery["record_keys"])
    st = {s[k] for s in state(out, 5)}
    assert recovered <= st and set(late["record_keys"]) <= st
    incompatible = defects(out, 4, "type_change_incompatible")[0]["record_keys"]
    assert not st & set(incompatible)


def test_referential_integrity_and_windows(out, universe):
    k = key_name(out)
    users = {u["user_id"] for u in universe["users"]}
    props = {p["property_id"] for p in universe["properties"]}
    w = assign_windows(universe)
    for n in range(1, 6):
        for data in files(out, n).values():
            for r in parse(data)[0]:
                assert int(r["user_id"]) in users
                assert r["property_id"] is None or int(r["property_id"]) in props
                assert w.user[int(r["user_id"])] <= n
                if r["property_id"] is not None:
                    assert w.property[int(r["property_id"])] <= n
                for imp in r.get("impressions") or []:
                    assert imp["property_id"] in props and w.property[imp["property_id"]] <= n
    assert k in out.manifest["contract"]["keys"]


def test_real_values_preserved(out, universe):
    st = state(out, 5)
    if out.feed == "clickstream":
        src = {(r["event"], (r["metadata"] or {}).get("device"), r["user_id"], r["property_id"],
                r["timestamp"].strftime("%Y-%m-%dT%H:%M:%S")) for r in universe["clickstream"]}
        for s in st:
            assert (s["event"], s["device"], s["user_id"], s["property_id"], s["timestamp"][:19]) in src
    else:
        src = {(r["view_id"], r["user_id"], r["property_id"], r["page_url"], r["timestamp"].strftime("%Y-%m-%dT%H:%M:%S"))
               for r in universe["page_views"]}
        for s in st:
            assert (s["view_id"], s["user_id"], s["property_id"], s["page_url"], s["timestamp"][:19]) in src


def test_deterministic(out, universe, cfg):
    again = FEEDS[out.feed][0](universe, cfg)
    assert again.data_files == out.data_files
    assert again.manifest_files == out.manifest_files


def test_write_output(out, cfg):
    res = write_output(out, cfg)
    assert res["files"] == len(out.data_files)
    assert os.path.exists(f"{cfg.staging_dir}/{out.feed}/batch_005/{out.feed}_005_02.ndjson")
    assert os.path.exists(f"{cfg.manifest_dir}/{out.feed}/manifest.json")


def test_page_views_with_repeated_view_ids(universe, cfg):
    # The real source repeats view_id; distinct rows must stay distinct events.
    rows = universe["page_views"]
    universe["page_views"] = [{**r, "view_id": 1 + i % 3} for i, r in enumerate(rows)]
    out = generate_page_views(universe, cfg)
    batches = out.manifest["batches"]
    quarantined = sum(b["expected_changes"]["incompatible_lines"] for b in batches)  # never re-sent
    assert batches[-1]["expected_state"]["rows"] == len(rows) - quarantined
