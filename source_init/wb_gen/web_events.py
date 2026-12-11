"""Web analytics feeds: clickstream and page_views as nested, append-only NDJSON.

Events are immutable. The real source columns stay at the top level of every line
with their source names; synthetic nesting around them (structs, arrays of structs,
nested arrays, maps, a double-encoded JSON string) exercises explicit schemas,
explode/posexplode and nested transforms. Batches never update or delete events:
003 only redelivers (at-least-once), 004 breaks schema and quality, 005 brings late
events and re-sends the events lost to malformed lines in 004.
"""

import json
from datetime import datetime, timedelta

from .common import canonical_json, stable_uuid
from .feed import FeedBuilder, FeedOutput
from .universe import NEW_FRACTION, assign_windows, delivery_time

DUP_FRACTION = 0.06
LATE_FRACTION = 0.05
MIN_EVENTS = 50
WATERMARK_DELAYS = {"1h": timedelta(hours=1), "1d": timedelta(days=1), "7d": timedelta(days=7)}

# Synthetic value pools. None of these exist in samples.wanderbricks.
APP_VERSIONS = ["3.1.0", "3.2.0", "3.2.1"]
SCREENS = [(390, 844), (820, 1180), (1440, 900), (1920, 1080)]
EXPERIMENTS = ["exp_search_ranking_v3", "exp_price_badge", "exp_map_first", "exp_checkout_2step", "exp_photo_grid", "ff_new_reviews_ui"]
VARIANTS = ["control", "treatment_a", "treatment_b"]
BADGES = ["new_listing", "rare_find", "guest_favourite", "price_drop"]
BROWSERS = ["Chrome", "Safari", "Firefox", "Edge", "WebView"]
OSES = ["iOS", "Android", "Windows", "macOS", "Linux"]
CONNECTIONS = ["wifi", "4g", "5g", "ethernet"]
TAGS = ["returning_visitor", "logged_in", "ad_blocker", "dark_mode"]
LANGS = ["en", "es", "fr", "de", "ja"]

CLK_SCHEMA_V1 = (
    "event_id string, schema_version int, event string, metadata struct<device:string,referrer:string>, "
    "property_id bigint, timestamp timestamp, user_id bigint, sent_at timestamp, "
    "context struct<session:struct<id:string>,page:struct<path:string>,"
    "client:struct<app:struct<name:string,version:string>,screen:struct<width:int,height:int>>,geo:struct<country:string>>, "
    "experiments map<string,string>, "
    "impressions array<struct<property_id:bigint,position:int,list_price:double,badges:array<string>>>, "
    "filters array<array<string>>, client_hints_json string"
)
CLK_SCHEMA_V2 = CLK_SCHEMA_V1.replace(
    "metadata struct<device:string,referrer:string>", "metadata struct<device:string,referrer:string,os:string>"
) + ", consent struct<analytics:boolean,ads:boolean>"
CLK_HINTS_SCHEMA = "struct<ua:struct<browser:string,os:string>,connection:struct<type:string,rtt_ms:int>,tags:array<string>>"

PGV_SCHEMA_V1 = (
    "event_id string, view_id bigint, schema_version int, user_id bigint, property_id bigint, page_url string, device_type string, "
    "referrer string, timestamp timestamp, sent_at timestamp, "
    "page struct<title:string,breadcrumbs:array<struct<level:int,label:string>>>, perf struct<ttfb_ms:int,load_ms:int>"
)
PGV_SCHEMA_V2 = PGV_SCHEMA_V1.replace(
    "page struct<title:string,", "page struct<title:string,lang:string,"
) + ", consent_given boolean"


def _iso(ts) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ" if ts.microsecond else "%Y-%m-%dT%H:%M:%SZ")


def _dumps(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def _epoch_object(ts) -> dict:
    return {"seconds": int((ts - datetime(1970, 1, 1)).total_seconds()), "nanos": ts.microsecond * 1000}


def _int(v):
    return None if v is None else int(v)


def _between(rng, start, end):
    return start + timedelta(seconds=rng.randint(1, int((end - start).total_seconds()) - 1))


def _chunks(items, n):
    return [items[i * len(items) // n : (i + 1) * len(items) // n] for i in range(n)]


def _fname(feed, batch, part):
    return f"{feed}_{batch:03d}_{part:02d}.ndjson"


def _line(key, rec, status="valid", text=None):
    return {"key": key, "rec": rec, "status": status, "text": _dumps(rec) if text is None else text}


def _out_of_order(lines, ts_of):
    """Keys whose event time is earlier than an event already seen earlier in the same file."""
    keys, latest = [], None
    for ln in lines:
        ts = ts_of[ln["key"]]
        if latest is not None and ts < latest:
            keys.append(ln["key"])
        latest = ts if latest is None else max(latest, ts)
    return keys


def _allocate(events, windows, rng):
    """Delivery batch per event: oldest 80% -> 001, next 10% -> 002, newest 10% -> 004,
    pushed to 002 when its user/property is only delivered in window 2, and a sample of
    001 events held back to 005 as late events."""
    n = len(events)
    cut2, cut4 = n - int(n * NEW_FRACTION), n - int(n * NEW_FRACTION / 2)
    out = {}
    for i, e in enumerate(events):
        row = e["row"]
        entity = max(windows.user.get(row["user_id"], 1), windows.property.get(row["property_id"], 1))
        out[e["key"]] = 1 if i < cut2 else 2 if i < cut4 else 4
        if out[e["key"]] == 1 and entity == 2:
            out[e["key"]] = 2
    first = [e["key"] for e in events if out[e["key"]] == 1]
    for k in rng.sample(first, max(1, int(len(first) * LATE_FRACTION))):
        out[k] = 5
    return out


def _build(fb: FeedBuilder, universe, events, render, state_row, cards, mutators, schemas, v2_changes) -> FeedOutput:
    """Shared five-batch timeline. `events` are sorted by (event time, key)."""
    cfg, feed, key_name = fb.cfg, fb.feed, fb.contract["keys"][0]
    if len(events) < MIN_EVENTS:
        raise ValueError(f"{feed}: need at least {MIN_EVENTS} events with a timestamp, got {len(events)}")
    windows = assign_windows(universe)
    batch_of = _allocate(events, windows, cfg.rng(feed, "allocate"))
    for e in events:
        e["batch"] = batch_of[e["key"]]
    by_key = {e["key"]: e for e in events}
    order = {e["key"]: i for i, e in enumerate(events)}
    ts_of = {e["key"]: e["ts"] for e in events}
    by_batch = {n: [e for e in events if e["batch"] == n] for n in (1, 2, 4, 5)}
    sent_rng = cfg.rng(feed, "sent_at")
    fresh_sent = {e["key"]: e["ts"] + timedelta(seconds=sent_rng.randint(1, 300)) for e in events}
    dt = lambda n: delivery_time(universe, n)
    state, first_line = {}, {}

    def emit(b, parts, extra=None):
        counts = {"valid": 0, "malformed": 0, "incompatible": 0}
        new_rows, dup = [], 0
        for i, lines in enumerate(parts, 1):
            b.add_file(_fname(feed, b.number, i), "".join(ln["text"] + "\n" for ln in lines).encode(), rows=len(lines))
            for ln in lines:
                counts[ln["status"]] += 1
                if ln["status"] != "valid":
                    continue
                if ln["key"] in state:
                    dup += 1
                else:
                    state[ln["key"]] = state_row(ln["rec"], b.number)
                    first_line[ln["key"]] = ln
                    new_rows.append(state[ln["key"]])
        b.set_expected_state(
            list(state.values()), [key_name],
            note=f"Deduplicated set of valid events delivered so far (first valid copy per {key_name}); late events included.",
        )
        b.expected_changes = {
            "raw_lines": sum(counts.values()),
            "valid_lines": counts["valid"],
            "new_events": len(new_rows),
            "duplicate_lines": dup,
            "malformed_lines": counts["malformed"],
            "incompatible_lines": counts["incompatible"],
            "invalid_rows": counts["malformed"] + counts["incompatible"],
            "state_rows": len(state),
            "cardinalities_new_events": cards(new_rows),
            "cardinalities_after_explode": cards(list(state.values())),
            **(extra or {}),
        }

    def fresh(e, version):
        return _line(e["key"], render(e, fresh_sent[e["key"]], version))

    b1 = fb.batch(1, "Historical events, one file per event-time range, lines sorted by event time")
    b1.schema = schemas[0]
    emit(b1, _chunks([fresh(e, 1) for e in by_batch[1]], 3))

    b2 = fb.batch(2, "New events (newer event times, or users/properties first delivered in window 2)")
    b2.schema = schemas[0]
    emit(b2, _chunks([fresh(e, 1) for e in by_batch[2]], 2))

    # 003: at-least-once redelivery. Same key, never different content except sent_at.
    b3 = fb.batch(3, "At-least-once redelivery of events from 001/002: duplicates only, no new events")
    b3.schema = schemas[0]
    rng = cfg.rng(feed, "duplicates")
    delivered = sorted(first_line, key=order.get)
    picks = rng.sample(delivered, max(3, int(len(delivered) * DUP_FRACTION)))
    third = len(picks) // 3
    exact, resent, double = (sorted(p, key=order.get) for p in (picks[:third], picks[third : 2 * third], picks[2 * third :]))

    def resend(k):
        return _line(k, {**first_line[k]["rec"], "sent_at": _iso(_between(rng, dt(2), dt(3)))})

    double_1 = {k: resend(k) for k in double}
    double_2 = {k: resend(k) for k in double}
    f1 = sorted([first_line[k] for k in exact] + list(double_1.values()), key=lambda ln: order[ln["key"]])
    f2 = sorted([resend(k) for k in resent] + list(double_2.values()), key=lambda ln: order[ln["key"]])
    emit(b3, [f1, f2])
    b3.add_defect("exact_duplicate", "Byte-identical redelivery of lines already delivered in 001/002.", exact,
                  f"Drop by {key_name}; expected state unchanged.", file=_fname(feed, 3, 1))
    b3.add_defect("duplicate_key", f"Same {key_name} re-sent with a new sent_at (collector retry). Not an update.", resent,
                  f"Drop by {key_name}, keep the first delivered copy; expected state unchanged.", file=_fname(feed, 3, 2))
    b3.add_defect("duplicate_key", f"Same {key_name} re-sent twice in this batch, once in each file, each with a different sent_at.",
                  double, f"Drop both copies by {key_name}; dedup must work across files of one batch.")

    # 004: schema v2 on every line, then disjoint groups of events each get one problem.
    b4 = fb.batch(4, "New events with schema evolution (schema_version 2) and quality problems")
    b4.schema = schemas[1]
    b4.schema_changes = [*v2_changes, "schema_version changes from 1 to 2"]
    rng = cfg.rng(feed, "batch_004")
    recs = {e["key"]: render(e, fresh_sent[e["key"]], 2) for e in by_batch[4]}
    remaining = [e["key"] for e in by_batch[4]]
    k = max(2, len(remaining) // (len(mutators) + 4))
    lines, part, groups = {}, {}, []
    for kind, desc, handling, file_part, status, eligible, mutate in mutators:
        cand = [key for key in remaining if eligible(recs[key])]
        chosen = sorted(rng.sample(cand, min(k, len(cand))), key=order.get)
        for key in chosen:
            if status == "malformed":
                full = _dumps(recs[key])
                lines[key] = _line(key, None, status, full[: len(full) // 2])
            else:
                mutate(recs[key])
                lines[key] = _line(key, recs[key], status)
            part[key] = file_part
        remaining = [key for key in remaining if key not in part]
        groups.append((kind, desc, handling, file_part, chosen))
    for i, key in enumerate(remaining):
        lines[key], part[key] = _line(key, recs[key]), 1 + i % 2
    files4 = [[lines[e["key"]] for e in by_batch[4] if part[e["key"]] == p] for p in (1, 2)]
    by_kind = {}
    for kind, _, _, _, chosen in groups:
        by_kind[kind] = by_kind.get(kind, 0) + len(chosen)
    emit(b4, files4, {"lines_by_defect_kind": by_kind})
    all4 = [e["key"] for e in by_batch[4]]
    for change in v2_changes:
        b4.add_defect("added_column", f"{change} (every line in this batch, both files).", all4,
                      "Evolve the schema (or rescue the field); keep the event.")
    malformed_keys, malformed_id = [], None
    for kind, desc, handling, file_part, chosen in groups:
        if chosen:
            defect_id = b4.add_defect(kind, desc, chosen, handling, file=_fname(feed, 4, file_part))
            if kind == "malformed_record":
                malformed_keys, malformed_id = chosen, defect_id

    # 005: late events from old clients (schema v1) plus recovery of the malformed lines.
    b5 = fb.batch(5, "Late events (old event time, schema 1), unordered files, and re-send of events lost to malformed lines in 004")
    b5.schema = {"mixed": "late lines use schema_version 1, recovery lines schema_version 2", "v1": schemas[0], "v2": schemas[1]}
    b5.schema_changes = ["No new fields. schema_version 1 lines (late, from old clients) reappear after version 2."]
    rng = cfg.rng(feed, "batch_005")
    late = [_line(e["key"], render(e, _between(rng, dt(4), dt(5)), 1)) for e in by_batch[5]]
    recovered = [_line(key, render(by_key[key], _between(rng, dt(4), dt(5)), 2)) for key in malformed_keys]
    rng.shuffle(late)
    rng.shuffle(recovered)
    max_seen = max(ts_of[key] for key in state)
    lateness = [max_seen - ts_of[ln["key"]] for ln in late]
    emit(b5, [late, recovered], {
        "late_events": len(late),
        "recovered_events": len(recovered),
        "max_event_time_through_004": _iso(max_seen),
        "late_lateness_hours": {"min": round(min(lateness).total_seconds() / 3600, 2),
                                "max": round(max(lateness).total_seconds() / 3600, 2)},
        "lines_behind_watermark": {
            name: sum(1 for ln in late + recovered if ts_of[ln["key"]] < max_seen - delay)
            for name, delay in WATERMARK_DELAYS.items()
        },
    })
    b5.add_defect("late_record", "Event time far behind the latest event time delivered through 004 (device was offline).",
                  [ln["key"] for ln in late],
                  "Append with the original event time. A streaming query with a watermark shorter than the lateness "
                  "drops them (see expected_changes.lines_behind_watermark); expected_state keeps them.",
                  file=_fname(feed, 5, 1))
    for p, part_lines in ((1, late), (2, recovered)):
        ooo = _out_of_order(part_lines, ts_of)
        if ooo:
            b5.add_defect("out_of_order", "Lines are not sorted by event time; these keys come after a later event in the same file.",
                          ooo, "Do not rely on file order; order and window by event time.", file=_fname(feed, 5, p))
    if malformed_keys:
        b5.add_defect("recovery", f"Valid re-send of the events lost to malformed lines in {malformed_id}.", malformed_keys,
                      "Accept as new events (first valid copy); state now includes them.", file=_fname(feed, 5, 2))
    return fb.build()


def _sorted_events(rows, key_fn):
    events = [{"key": key_fn(r), "row": r, "ts": r["timestamp"]} for r in rows if r["timestamp"] is not None]
    return sorted(events, key=lambda e: (e["ts"], str(e["key"])))


def _skipped_note(rows):
    skipped = sum(1 for r in rows if r["timestamp"] is None)
    return [f"{skipped} source rows without timestamp were skipped."] if skipped else []


def _common_notes(key_name):
    return [
        "Real source columns keep their names and values at the top level of each line.",
        "sent_at is synthetic: collector send time. Fresh events: event time + 1..300 s. Redeliveries (003), late "
        "events and recovery lines (005): between the previous and the current batch delivery time.",
        "schema_version is synthetic: 1 in 001-003 and late 005 lines, 2 in 004 and 005 recovery lines.",
        f"Delivery is append-only and at-least-once: deduplicate on {key_name}; no updates, no deletes.",
        "Windows: oldest 80% of events by event time in 001, next 10% in 002, newest 10% in 004; events whose "
        "user/property first arrives in window 2 go to 002; 5% of 001 events are held back to 005 as late events.",
    ]


def generate_clickstream(universe: dict, cfg) -> FeedOutput:
    feed = "clickstream"
    rows = universe["clickstream"]
    seen = {}

    def key_fn(r):
        # The source has no event id; identical rows get an occurrence number so they stay distinct events.
        base = canonical_json(r)
        seen[base] = seen.get(base, 0) + 1
        return stable_uuid(feed, base, seen[base])

    events = _sorted_events(sorted(rows, key=canonical_json), key_fn)
    by_key = {e["key"]: e for e in events}
    windows = assign_windows(universe)
    country = {u["user_id"]: u["country"] for u in universe["users"]}
    price = {p["property_id"]: p["base_price"] for p in universe["properties"]}
    pools = {n: sorted(p for p in price if windows.property.get(p, 1) <= n) for n in (1, 2, 4, 5)}
    filter_domain = sorted(
        {p["property_type"] for p in universe["properties"] if p["property_type"]}
        | {a["name"] for a in universe["amenities"] if a["name"]}
    )

    def experiments(uid):
        r = cfg.rng(feed, "experiments", str(uid))
        return {name: r.choice(VARIANTS) for name in sorted(r.sample(EXPERIMENTS, r.randint(0, 3)))}

    def render(e, sent_at, version):
        row, r = e["row"], cfg.rng(feed, "render", e["key"])
        pid, uid = row["property_id"], row["user_id"]
        os_name = r.choice(OSES)
        md = row["metadata"]
        if md is not None:
            md = {"device": md.get("device"), "referrer": md.get("referrer")}
            if version >= 2:
                md["os"] = os_name
        rec = {
            "event_id": e["key"],
            "schema_version": version,
            "event": row["event"],
            "metadata": md,
            "property_id": pid,
            "timestamp": _iso(row["timestamp"]),
            "user_id": uid,
            "sent_at": _iso(sent_at),
        }
        if version >= 2:
            rec["consent"] = {"analytics": r.random() < 0.9, "ads": r.random() < 0.5}
        width, height = r.choice(SCREENS)
        rec["context"] = {
            "session": {"id": stable_uuid("session", uid, row["timestamp"].date())},
            "page": {"path": f"/property/{pid}" if pid is not None else "/search"},
            "client": {"app": {"name": "wanderbricks-web", "version": r.choice(APP_VERSIONS)},
                       "screen": {"width": width, "height": height}},
            "geo": {"country": country.get(uid)},
        }
        rec["experiments"] = experiments(uid)
        pool = pools[e["batch"]]
        shown = r.sample(pool, min(r.randint(0, 6), len(pool)))
        rec["impressions"] = [
            {"property_id": p, "position": i, "list_price": price[p], "badges": r.sample(BADGES, r.randint(0, 2))}
            for i, p in enumerate(shown, 1)
        ]
        rec["filters"] = [
            r.sample(filter_domain, r.randint(1, min(3, len(filter_domain))))
            for _ in range(r.randint(0, 3) if filter_domain else 0)
        ]
        rec["client_hints_json"] = _dumps({
            "ua": {"browser": r.choice(BROWSERS), "os": os_name},
            "connection": {"type": r.choice(CONNECTIONS), "rtt_ms": r.randint(10, 400)},
            "tags": r.sample(TAGS, r.randint(0, 2)),
        })
        return rec

    def state_row(rec, batch):
        md, imps, exps, filters = rec["metadata"] or {}, rec.get("impressions"), rec.get("experiments"), rec["filters"]
        try:
            json.loads(rec["client_hints_json"])
            hints_valid = True
        except ValueError:
            hints_valid = False
        return {
            "event_id": rec["event_id"],
            "event": rec["event"],
            "device": md.get("device"),
            "referrer": md.get("referrer"),
            "property_id": _int(rec["property_id"]),
            "user_id": _int(rec["user_id"]),
            "timestamp": rec["timestamp"],
            "first_batch": batch,
            "impressions_count": None if imps is None else len(imps),
            "impression_badges_count": sum(len(i["badges"]) for i in imps or []),
            "filter_groups_count": len(filters),
            "filter_values_count": sum(len(g) for g in filters),
            "experiments_count": None if exps is None else len(exps),
            "client_hints_valid": hints_valid,
        }

    def cards(states):
        return {
            "events": len(states),
            "impressions_explode": sum(s["impressions_count"] or 0 for s in states),
            "impressions_explode_outer": sum(max(1, s["impressions_count"] or 0) for s in states),
            "impression_badges_explode": sum(s["impression_badges_count"] for s in states),
            "filter_groups_explode": sum(s["filter_groups_count"] for s in states),
            "filter_values_flatten_explode": sum(s["filter_values_count"] for s in states),
            "experiments_map_explode": sum(s["experiments_count"] or 0 for s in states),
            "naive_impressions_x_filter_groups": sum((s["impressions_count"] or 0) * s["filter_groups_count"] for s in states),
            "client_hints_invalid": sum(1 for s in states if not s["client_hints_valid"]),
        }

    def prices_to_str(rec):
        for i in rec["impressions"]:
            i["list_price"] = None if i["list_price"] is None else f"{i['list_price']:.2f}"

    def ts_to_object(rec):
        rec["timestamp"] = _epoch_object(by_key[rec["event_id"]]["ts"])

    always = lambda rec: True
    mutators = [
        ("type_change_compatible", "user_id sent as a numeric JSON string (e.g. \"10023\") instead of a number.",
         "Cast to bigint and keep the event. A strict bigint schema flags it as a mismatch: read it as string or "
         "from rescued data, then cast.", 1, "valid", always, lambda rec: rec.update(user_id=str(rec["user_id"]))),
        ("type_change_compatible", "impressions[].list_price sent as a string (e.g. \"120.00\") instead of a number.",
         "Cast to double inside the array (transform) and keep the event.", 1, "valid",
         lambda rec: any(i["list_price"] is not None for i in rec["impressions"]), prices_to_str),
        ("missing_field", "metadata.referrer key absent.", "Treat as null referrer; keep the event.", 1, "valid",
         lambda rec: rec["metadata"] is not None, lambda rec: rec["metadata"].pop("referrer")),
        ("missing_field", "experiments map absent.", "Treat as null map (no rows when exploded); keep the event.",
         1, "valid", always, lambda rec: rec.pop("experiments")),
        ("null_vs_empty_array", "impressions is null; other events carry an empty array [].",
         "Keep the event. explode drops it, explode_outer keeps one row with a null impression; same for [].",
         1, "valid", always, lambda rec: rec.update(impressions=None)),
        ("invalid_inner_json", "Outer line is valid JSON but client_hints_json holds a Python repr (single quotes), "
         "not JSON.", "Keep the event; from_json returns null for the inner payload. Flag it "
         "(client_hints_valid=false in expected state) or quarantine the inner payload only.", 2, "valid", always,
         lambda rec: rec.update(client_hints_json=str(json.loads(rec["client_hints_json"])))),
        ("type_change_incompatible", "timestamp sent as an object {seconds, nanos} instead of an ISO-8601 string.",
         "Quarantine the line (event time unusable under the contract); not in expected state.", 2, "incompatible",
         always, ts_to_object),
        ("malformed_record", "Line truncated mid-record; not parseable as JSON.",
         "Quarantine the raw line (corrupt record); the events are re-sent in batch 005.", 2, "malformed", always, None),
    ]
    contract = {
        "source_system": "Wanderbricks web/app event collector (samples.wanderbricks.clickstream)",
        "file_format": "ndjson",
        "delivery": "append_only",
        "grain": "one line per event delivery; one event per event_id",
        "keys": ["event_id"],
        "ordering": "001-004: lines sorted by event time within a file; 003 duplicates follow original event order; "
                    "005: unordered (out_of_order defects)",
        "timestamp_semantics": "timestamp = event time from the source, UTC, ISO-8601 with Z; sent_at = synthetic "
                               "collector send time, UTC",
        "delete_semantics": "none: immutable events, never updated or deleted; redeliveries are duplicates",
    }
    notes = _common_notes("event_id") + _skipped_note(rows) + [
        "Real fields: event, metadata.device, metadata.referrer, property_id, timestamp, user_id.",
        "Synthetic: event_id (uuid5 of the source row + occurrence number; the source has no id), schema_version, "
        "sent_at, context.*, experiments, impressions, filters, client_hints_json, and in 004+ consent and metadata.os.",
        "impressions: array of structs with 1-based position (posexplode pos + 1 == position); property_id refers to "
        "properties delivered no later than the event; list_price = properties.base_price.",
        "filters: array of arrays (OR of AND groups) of property_type and amenity names read from the universe.",
        "experiments: map with dynamic keys, stable per user. client_hints_json: double-encoded JSON, schema "
        + CLK_HINTS_SCHEMA + ".",
        "impressions and filters are independent arrays: exploding both multiplies rows; "
        "expected_changes.*.naive_impressions_x_filter_groups is that wrong count.",
    ]
    fb = FeedBuilder(feed, "CLK", cfg, contract, notes)
    v2 = ["New top-level field consent struct<analytics:boolean,ads:boolean>", "New nested field metadata.os string"]
    schemas = ({"ddl": CLK_SCHEMA_V1, "client_hints_json": CLK_HINTS_SCHEMA},
               {"ddl": CLK_SCHEMA_V2, "client_hints_json": CLK_HINTS_SCHEMA})
    return _build(fb, universe, events, render, state_row, cards, mutators, schemas, v2)


def generate_page_views(universe: dict, cfg) -> FeedOutput:
    feed = "page_views"
    rows = universe["page_views"]
    seen = {}

    def key_fn(r):
        # view_id is not unique in the real source, so it cannot identify an event.
        base = canonical_json(r)
        seen[base] = seen.get(base, 0) + 1
        return stable_uuid(feed, base, seen[base])

    events = _sorted_events(sorted(rows, key=canonical_json), key_fn)
    by_key = {e["key"]: e for e in events}
    props = {p["property_id"]: p for p in universe["properties"]}
    dests = {d["destination_id"]: d for d in universe["destinations"]}

    def crumbs(pid):
        prop = props.get(pid)
        if prop is None:
            return []
        dest = dests.get(prop["destination_id"]) or {}
        labels = [dest.get("country"), dest.get("destination"), prop["title"]]
        return [{"level": i, "label": label} for i, label in enumerate(labels, 1)]

    def render(e, sent_at, version):
        row, r = e["row"], cfg.rng(feed, "render", str(e["key"]))
        pid = row["property_id"]
        rec = {
            "event_id": e["key"],
            "view_id": row["view_id"],
            "schema_version": version,
            "user_id": row["user_id"],
            "property_id": pid,
            "page_url": row["page_url"],
            "device_type": row["device_type"],
            "referrer": row["referrer"],
            "timestamp": _iso(row["timestamp"]),
            "sent_at": _iso(sent_at),
        }
        if version >= 2:
            rec["consent_given"] = r.random() < 0.9
        page = {"title": (props.get(pid) or {}).get("title")}
        if version >= 2:
            page["lang"] = r.choice(LANGS)
        page["breadcrumbs"] = crumbs(pid)
        rec["page"] = page
        ttfb = r.randint(20, 800)
        rec["perf"] = {"ttfb_ms": ttfb, "load_ms": ttfb + r.randint(200, 3000)}
        return rec

    def state_row(rec, batch):
        bc = rec["page"]["breadcrumbs"]
        return {
            "event_id": rec["event_id"],
            "view_id": _int(rec["view_id"]),
            "user_id": _int(rec["user_id"]),
            "property_id": _int(rec["property_id"]),
            "page_url": rec["page_url"],
            "device_type": rec.get("device_type"),
            "referrer": rec["referrer"],
            "timestamp": rec["timestamp"],
            "first_batch": batch,
            "breadcrumbs_count": None if bc is None else len(bc),
        }

    def cards(states):
        return {
            "views": len(states),
            "breadcrumbs_explode": sum(s["breadcrumbs_count"] or 0 for s in states),
            "breadcrumbs_explode_outer": sum(max(1, s["breadcrumbs_count"] or 0) for s in states),
        }

    def ts_to_object(rec):
        rec["timestamp"] = _epoch_object(by_key[rec["event_id"]]["ts"])

    always = lambda rec: True
    mutators = [
        ("type_change_compatible", "property_id sent as a numeric JSON string instead of a number.",
         "Cast to bigint and keep the view. A strict bigint schema flags it as a mismatch: read it as string or "
         "from rescued data, then cast.", 1, "valid", lambda rec: rec["property_id"] is not None,
         lambda rec: rec.update(property_id=str(rec["property_id"]))),
        ("missing_field", "device_type key absent.", "Treat as null device_type; keep the view.", 1, "valid", always,
         lambda rec: rec.pop("device_type")),
        ("null_vs_empty_array", "page.breadcrumbs is null; views without a property carry an empty array [].",
         "Keep the view. explode drops it, explode_outer keeps one row with a null crumb.", 1, "valid", always,
         lambda rec: rec["page"].update(breadcrumbs=None)),
        ("type_change_incompatible", "timestamp sent as an object {seconds, nanos} instead of an ISO-8601 string.",
         "Quarantine the line (event time unusable under the contract); not in expected state.", 2, "incompatible",
         always, ts_to_object),
        ("malformed_record", "Line truncated mid-record; not parseable as JSON.",
         "Quarantine the raw line (corrupt record); the views are re-sent in batch 005.", 2, "malformed", always, None),
    ]
    contract = {
        "source_system": "Wanderbricks web page-view tracker (samples.wanderbricks.page_views)",
        "file_format": "ndjson",
        "delivery": "append_only",
        "grain": "one line per page-view delivery; one page view per event_id",
        "keys": ["event_id"],
        "ordering": "001-004: lines sorted by event time within a file; 005: unordered (out_of_order defects)",
        "timestamp_semantics": "timestamp = view time from the source, UTC, ISO-8601 with Z; sent_at = synthetic "
                               "tracker send time, UTC",
        "delete_semantics": "none: immutable events, never updated or deleted; redeliveries are duplicates",
    }
    notes = _common_notes("event_id") + _skipped_note(rows) + [
        "Real fields: view_id, user_id, property_id, page_url, device_type, referrer, timestamp. view_id is NOT unique in "
        "samples.wanderbricks.page_views, so it is only a regular column here.",
        "Synthetic: event_id (uuid5 of the source row + occurrence number; identifies one page view), schema_version, sent_at, page (title from properties, breadcrumbs from destination/property), perf, "
        "and in 004+ consent_given and page.lang.",
        "page.breadcrumbs: array of structs with 1-based level; empty array when the view has no known property.",
    ]
    fb = FeedBuilder(feed, "PGV", cfg, contract, notes)
    v2 = ["New top-level field consent_given boolean", "New nested field page.lang string"]
    return _build(fb, universe, events, render, state_row, cards, mutators, (PGV_SCHEMA_V1, PGV_SCHEMA_V2), v2)
