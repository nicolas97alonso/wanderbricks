import json
import os

import pytest

from wb_gen import api_payloads
from wb_gen.feed import write_output
from wb_gen.universe import assign_windows, delivery_time

GENERATORS = [api_payloads.generate_hosts, api_payloads.generate_properties, api_payloads.generate_support_logs]


@pytest.fixture
def outs(universe, cfg):
    return {g.__name__: g(universe, cfg) for g in GENERATORS}


def batches(out):
    return out.manifest["batches"]


def defects(out, n, kind):
    return [d for d in batches(out)[n - 1]["defects"] if d["kind"] == kind]


def malformed(out):
    return {f"{b['batch']}/{d['file']}" for b in batches(out) for d in b["defects"] if d["kind"] == "malformed_file"}


def pages(out, n):
    """Parsed pages of batch n in file order (malformed files skipped)."""
    bad = malformed(out)
    return [json.loads(c) for p, c in out.data_files if p.startswith(f"batch_{n:03d}/") and p not in bad]


def records(out, n):
    return [r for d in pages(out, n) for r in d["data"]]


def state(out, n):
    content = dict(out.manifest_files)[f"expected_state_batch_{n:03d}.jsonl"]
    return [json.loads(line) for line in content.decode().splitlines()]


@pytest.mark.parametrize("gen", GENERATORS)
def test_pages_parse_and_counts_match_manifest(gen, universe, cfg):
    out = gen(universe, cfg)
    content = dict(out.data_files)
    bad = malformed(out)
    assert bool(bad) == (gen is api_payloads.generate_support_logs)
    for b in batches(out):
        assert b["file_count"] >= 1
        for f in b["files"]:
            assert f["name"].startswith(out.feed) and f["name"].endswith(".json")
            if f["path"] in bad:
                with pytest.raises(ValueError):
                    json.loads(content[f["path"]])
                continue
            doc = json.loads(content[f["path"]])
            assert set(doc) == {"request", "data", "pagination", "meta"}
            assert len(doc["data"]) == f["rows"]
            assert b"\n  " in content[f["path"]], "pages are pretty-printed multiline JSON"


@pytest.mark.parametrize("gen", GENERATORS)
def test_deterministic_bytes(gen, universe, cfg):
    a, b = gen(universe, cfg), gen(universe, cfg)
    assert a.data_files == b.data_files
    assert a.manifest_files == b.manifest_files


@pytest.mark.parametrize("gen", GENERATORS)
def test_expected_state_consistent_with_changes(gen, universe, cfg):
    out = gen(universe, cfg)
    key = out.manifest["contract"]["keys"][0]
    prev = 0
    for n, b in enumerate(batches(out), 1):
        rows = state(out, n)
        keys = [r[key] for r in rows]
        assert len(keys) == len(set(keys)) == b["expected_state"]["rows"]
        ch = b["expected_changes"]
        assert len(rows) == prev + ch["inserts"] - ch["deletes"]
        prev = len(rows)
        delivered = records(out, n)
        assert ch["records_delivered"] == len(delivered)
        assert ch["distinct_keys_delivered"] == len({r[key] for r in delivered})
        for child, count in ch["child_rows_after_explode"].items():
            field = "amenity_groups" if child == "amenity_group_items" else child
            if field == "amenity_groups":
                actual = sum(len(g) for r in rows for g in r[field] or [])
            else:
                actual = sum(len(r[field] or []) for r in rows)
            assert actual == count, (n, child)


def test_write_output(outs, cfg):
    for out in outs.values():
        info = write_output(out, cfg)
        assert os.path.exists(f"{info['data_dir']}/batch_001/{out.feed}_001_01.json")
        assert os.path.exists(f"{info['manifest_dir']}/manifest.json")


# ------------------------------------------------------------------ hosts


def test_hosts_snapshot_windows_and_personal_values(universe, cfg):
    out = api_payloads.generate_hosts(universe, cfg)
    w = assign_windows(universe)
    assert {r["host_id"] for r in records(out, 1)} == {k for k, v in w.host.items() if v == 1}
    real = {h["host_id"]: h for h in universe["hosts"]}
    emails = {e["email"] for e in universe["employees"]}
    for r in records(out, 2):
        assert r["name"] != real[r["host_id"]]["name"]
        assert r["contact"]["email"].endswith("@example.com")
        assert all(e["contact"]["email"] not in emails for e in r["employees"])
        assert isinstance(r["response_stats"], dict) and r["response_stats"]


def test_hosts_window2_host_arrives_in_002(universe, cfg):
    # The default fixture has no window-2 host; give the only window-2 property its own new host.
    w = assign_windows(universe)
    prop = next(p for p in universe["properties"] if w.property[p["property_id"]] == 2)
    universe["hosts"].append({**universe["hosts"][0], "host_id": 999})
    prop["host_id"] = 999
    out = api_payloads.generate_hosts(universe, cfg)
    assert 999 not in {r["host_id"] for r in records(out, 1)}
    assert 999 in {r["host_id"] for r in records(out, 2)}
    assert batches(out)[1]["expected_changes"]["inserts"] == 1


def test_hosts_003_page_overlap_duplicate(universe, cfg):
    out = api_payloads.generate_hosts(universe, cfg)
    (d,) = defects(out, 3, "exact_duplicate")
    p = pages(out, 3)
    assert p[0]["data"][-1] == p[1]["data"][0]
    assert p[0]["data"][-1]["host_id"] == d["record_keys"][0]
    s2 = {r["host_id"]: r for r in state(out, 2)}
    s3 = {r["host_id"]: r for r in state(out, 3)}
    assert any(s2[k]["rating"] != s3[k]["rating"] for k in s3)


def test_hosts_004_quality(universe, cfg):
    out = api_payloads.generate_hosts(universe, cfg)
    recs = {r["host_id"]: r for r in records(out, 4)}
    assert all(isinstance(r["rating"], str) for r in recs.values() if r["rating"] is not None)
    (bad,) = defects(out, 4, "invalid_value")
    (missing,) = defects(out, 4, "missing_field")
    assert recs[bad["record_keys"][0]]["rating"] == "not_rated"
    assert "country" not in recs[missing["record_keys"][0]]
    assert all("profile_url" in r and "preferred_channel" in r["contact"] for r in recs.values())
    p = pages(out, 4)
    assert p[-1]["pagination"]["total_pages"] == len(p) + 1 and p[-1]["pagination"]["has_more"]
    assert p[-1]["pagination"]["total_records"] == len(recs)
    s3 = {r["host_id"]: r for r in state(out, 3)}
    s4 = {r["host_id"]: r for r in state(out, 4)}
    assert s4[bad["record_keys"][0]] == s3[bad["record_keys"][0]]
    assert s4[missing["record_keys"][0]]["country"] is None


def test_hosts_005_deletes_and_deactivation(universe, cfg):
    out = api_payloads.generate_hosts(universe, cfg)
    (d,) = defects(out, 5, "snapshot_delete")
    delivered = {r["host_id"]: r for r in records(out, 5)}
    assert not set(d["record_keys"]) & set(delivered)
    assert {r["host_id"] for r in state(out, 5)} == set(delivered)
    for k in batches(out)[4]["expected_changes"]["deactivated"]:
        assert delivered[k]["is_active"] is False
    assert all(isinstance(r["rating"], (float, int)) for r in delivered.values() if r["rating"] is not None)


# ------------------------------------------------------------------ properties


def test_properties_reference_hosts_in_same_batch(universe, cfg):
    hosts = api_payloads.generate_hosts(universe, cfg)
    props = api_payloads.generate_properties(universe, cfg)
    for n in range(1, 6):
        host_ids = {r["host_id"] for r in records(hosts, n)}
        assert {r["host_id"] for r in records(props, n)} <= host_ids, n
        assert {r["host_id"] for r in state(props, n)} <= {r["host_id"] for r in state(hosts, n)}, n


def test_properties_nested_shapes(universe, cfg):
    out = api_payloads.generate_properties(universe, cfg)
    for r in records(out, 2):
        assert set(json.loads(r["capacity_json"])) == {"max_guests", "bedrooms", "bathrooms"}
        seqs = [i["sequence"] for i in r["images"]]
        assert seqs == sorted(seqs)
        assert all(isinstance(g, list) for g in r["amenity_groups"])
        assert sum(len(g) for g in r["amenity_groups"]) == len(r["amenities"])
        assert all(isinstance(v, str) for v in r["attributes"].values())
        assert {"destination_id", "coordinates"} <= set(r["location"])


def test_properties_003_duplicates(universe, cfg):
    out = api_payloads.generate_properties(universe, cfg)
    (exact,) = defects(out, 3, "exact_duplicate")
    (dk,) = defects(out, 3, "duplicate_key")
    p = pages(out, 3)
    assert p[0]["data"][-1] == p[1]["data"][0] and p[0]["data"][-1]["property_id"] == exact["record_keys"][0]
    old, new = p[1]["data"][-1], p[2]["data"][0]
    assert old["property_id"] == new["property_id"] == dk["record_keys"][0]
    assert old["pricing"] != new["pricing"]
    s3 = {r["property_id"]: r for r in state(out, 3)}
    assert s3[new["property_id"]]["pricing"] == new["pricing"]


def test_properties_004_quality(universe, cfg):
    out = api_payloads.generate_properties(universe, cfg)
    recs = {r["property_id"]: r for r in records(out, 4)}
    (inner,) = defects(out, 4, "invalid_inner_json")
    (fmt,) = defects(out, 4, "inconsistent_format")
    with pytest.raises(ValueError):
        json.loads(recs[inner["record_keys"][0]]["capacity_json"])
    for k, r in recs.items():
        if k != inner["record_keys"][0]:
            json.loads(r["capacity_json"])
    emptied, nulled = fmt["record_keys"]
    assert recs[emptied]["images"] == [] and recs[nulled]["images"] is None
    s3 = {r["property_id"]: r for r in state(out, 3)}
    s4 = {r["property_id"]: r for r in state(out, 4)}
    assert s4[inner["record_keys"][0]] == s3[inner["record_keys"][0]]
    assert s4[emptied]["images"] == s4[nulled]["images"] == []
    assert all("review_count" in r for r in recs.values())


def test_properties_005_deletes_follow_hosts(universe, cfg):
    hosts = api_payloads.generate_hosts(universe, cfg)
    props = api_payloads.generate_properties(universe, cfg)
    (hd,) = defects(hosts, 5, "snapshot_delete")
    (pd,) = defects(props, 5, "snapshot_delete")
    owned = {p["property_id"] for p in universe["properties"] if p["host_id"] in hd["record_keys"]}
    assert owned <= set(pd["record_keys"])
    assert not {r["property_id"] for r in records(props, 5)} & set(pd["record_keys"])
    assert batches(props)[4]["expected_changes"]["deletes"] == len(pd["record_keys"])


# ------------------------------------------------------------------ support logs


def test_tickets_users_exist_except_orphan(universe, cfg):
    out = api_payloads.generate_support_logs(universe, cfg)
    users = {u["user_id"] for u in universe["users"]}
    (orphan,) = defects(out, 4, "orphan_fk")
    for n in range(1, 6):
        for r in records(out, n):
            assert r["user_id"] in users or r["ticket_id"] in orphan["record_keys"]
    assert orphan["record_keys"][0] not in {r["ticket_id"] for r in state(out, 5)}


def test_tickets_cover_source_once(universe, cfg):
    out = api_payloads.generate_support_logs(universe, cfg)
    (orphan,) = defects(out, 4, "orphan_fk")
    first = [r["ticket_id"] for n in (1, 2) for r in records(out, n)]
    late = defects(out, 5, "late_record")[0]["record_keys"]
    assert len(first) == len(set(first))
    assert set(first) | set(late) | set(orphan["record_keys"]) == {
        t["ticket_id"] for t in universe["customer_support_logs"]
    }
    cutoff = delivery_time(universe, 1).strftime("%Y-%m-%dT%H:%M:%S")
    assert all(r["created_at"] < cutoff for r in records(out, 5) if r["ticket_id"] in late)


def test_tickets_003_appended_messages_and_duplicates(universe, cfg):
    out = api_payloads.generate_support_logs(universe, cfg)
    s2 = {r["ticket_id"]: r for r in state(out, 2)}
    s3 = {r["ticket_id"]: r for r in state(out, 3)}
    changed = [k for k in s3 if s3[k] != s2[k]]
    assert len(changed) == batches(out)[2]["expected_changes"]["updates"]
    appended = 0
    for k in changed:
        old, new = s2[k]["messages"] or [], s3[k]["messages"]
        assert new[: len(old)] == old, "messages are appended, order preserved"
        appended += len(new) - len(old)
    assert appended == batches(out)[2]["expected_changes"]["messages_appended"]
    (dk,) = defects(out, 3, "duplicate_key")
    p = pages(out, 3)
    early, late = p[0]["data"][0], p[-1]["data"][-1]
    assert early["ticket_id"] == late["ticket_id"] == dk["record_keys"][0]
    assert len(late["messages"]) == len(early["messages"]) + 1
    assert s3[late["ticket_id"]] == late
    (ex,) = defects(out, 3, "exact_duplicate")
    assert p[0]["data"][-1] == p[1]["data"][0] and p[1]["data"][0]["ticket_id"] == ex["record_keys"][0]


def test_tickets_004_malformed_page_recovered_in_005(universe, cfg):
    out = api_payloads.generate_support_logs(universe, cfg)
    (bad,) = defects(out, 4, "malformed_file")
    pending = set(bad["record_keys"])
    s3 = {r["ticket_id"]: r for r in state(out, 3)}
    s4 = {r["ticket_id"]: r for r in state(out, 4)}
    for k in pending:
        assert s4[k] == s3[k]
    (redo,) = defects(out, 5, "redelivery")
    doc = json.loads(dict(out.data_files)[f"batch_005/{redo['file']}"])
    assert doc["meta"]["redelivery_of"] == bad["file"]
    assert {r["ticket_id"] for r in doc["data"]} == pending
    s5 = {r["ticket_id"]: r for r in state(out, 5)}
    for r in doc["data"]:
        assert s5[r["ticket_id"]] == r and "updated_at" in r
        assert all("message_id" in m for m in r["messages"])
