"""External REST APIs: hosts, properties, customer_support_logs as static paginated JSON pages.

Each page is one pretty-printed (multiline) JSON document:
    {"request": {...}, "data": [records], "pagination": {...}, "meta": {"extracted_at", "api_version"}}
Records are always in the top-level "data" array. Pages use offset pagination (page/page_size/has_more).

hosts and properties are full snapshots (absence means deletion). customer_support_logs is an
incremental feed: a ticket re-sent later replaces the earlier version (upsert by ticket_id).

Each generator keeps two in-memory models: `source` (what the provider holds now, in conformed
shape) and `state` (what a correct pipeline holds after the batch). They differ only where a
delivered record is invalid and must be quarantined; expected state is always taken from `state`.
"""

import copy
import json
from datetime import timedelta
from math import ceil

from .common import canonical_json, stable_uuid, synthetic_person, to_jsonable
from .config import GenConfig
from .feed import FeedBuilder, FeedOutput
from .universe import NEW_FRACTION, assign_windows, delivery_time

ENVELOPE = (
    "request struct<method:string,endpoint:string,params:struct<...>>, data array<record>, "
    "pagination struct<page:bigint,page_size:bigint,total_pages:bigint,total_records:bigint,has_more:boolean>, "
    "meta struct<extracted_at:string(ISO-8601 UTC 'Z'),api_version:string>"
)
HOST_V1 = (
    "host_id bigint, name string, is_verified boolean, is_active boolean, rating double, country string, "
    "joined_at string(date), contact struct<email:string,phone:string>, "
    "employees array<struct<employee_id:bigint,name:string,role:string,contact:struct<email:string,phone:string>,"
    "country:string,joined_at:string(date),end_service_date:string(date),is_currently_employed:boolean>>, "
    "response_stats map<string(country_code),struct<response_rate:double,median_response_minutes:bigint>>"
)
HOST_V2 = (
    HOST_V1.replace(
        "contact struct<email:string,phone:string>, employees",
        "contact struct<email:string,phone:string,preferred_channel:string>, employees",
    )
    + ", profile_url string"
)
PROPERTY_V1 = (
    "property_id bigint, host_id bigint, title string, description string, property_type string, created_at string(date), "
    "location struct<destination_id:bigint,coordinates:struct<lat:double,lon:double>>, "
    "pricing struct<base_price:double,cleaning_fee:double>, "
    "capacity_json string(JSON object {max_guests:int,bedrooms:int,bathrooms:int}), "
    "amenities array<struct<amenity_id:bigint,name:string,category:string,icon:string>>, "
    "amenity_groups array<array<bigint>>, attributes map<string,string>, "
    "images array<struct<image_id:bigint,url:string,sequence:int,is_primary:boolean,uploaded_at:string(date)>>"
)
PROPERTY_V2 = (
    PROPERTY_V1.replace("uploaded_at:string(date)>>", "uploaded_at:string(date),alt_text:string>>")
    + ", review_count bigint"
)
TICKET_V1 = (
    "ticket_id string, user_id bigint, support_agent_id string, created_at string, "
    "messages array<struct<message:string,sender:string,sentiment:string,timestamp:string>>"
)
TICKET_V2 = TICKET_V1.replace("timestamp:string>>", "timestamp:string,message_id:string>>") + ", updated_at string"


def _iso(ts) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def _round(v, digits):
    # Spark float columns arrive as float32 noise (4.300000190734863); the API publishes rounded numbers.
    return None if v is None else round(v, digits)


def _dump(doc) -> bytes:
    return (json.dumps(to_jsonable(doc), indent=2, ensure_ascii=False) + "\n").encode()


def _page_docs(universe, n, endpoint, records, page_size, total_records, api_version, params=None) -> list[dict]:
    pages = [records[i : i + page_size] for i in range(0, len(records), page_size)]
    start = delivery_time(universe, n) - timedelta(hours=1)
    return [
        {
            "request": {
                "method": "GET",
                "endpoint": endpoint,
                "params": {**(params or {}), "page": i, "page_size": page_size},
            },
            "data": data,
            "pagination": {
                "page": i,
                "page_size": page_size,
                "total_pages": len(pages),
                "total_records": total_records,
                "has_more": i < len(pages),
            },
            "meta": {"extracted_at": _iso(start + timedelta(seconds=30 * (i - 1))), "api_version": api_version},
        }
        for i, data in enumerate(pages, 1)
    ]


def _file_name(feed, n, part) -> str:
    return f"{feed}_{n:03d}_{part:02d}.json"


def _add_docs(batch, feed, docs, first_part=1) -> list[str]:
    return [
        batch.add_file(_file_name(feed, batch.number, p), _dump(d), rows=len(d["data"]))
        for p, d in enumerate(docs, first_part)
    ]


def _child_counts(records, children) -> dict:
    return {name: sum(fn(r) for r in records) for name, fn in children.items()}


def _close(batch, key, prev, state, delivered, children, **extra) -> None:
    """Expected changes from the state diff plus delivered/exploded child counts, then expected state."""
    batch.expected_changes = {
        "records_delivered": len(delivered),
        "distinct_keys_delivered": len({r[key] for r in delivered}),
        "inserts": sum(k not in prev for k in state),
        "updates": sum(k in prev and canonical_json(prev[k]) != canonical_json(state[k]) for k in state),
        "deletes": sum(k not in state for k in prev),
        "duplicate_rows": 0,
        "invalid_rows": 0,
        **extra,
        "child_rows_delivered": _child_counts(delivered, children),
        "child_rows_after_explode": _child_counts(state.values(), children),
    }
    batch.set_expected_state(list(state.values()), [key])


def _snapshot_deletes(universe, cfg: GenConfig) -> tuple[set, set]:
    """Hosts removed in batch 005 and the properties removed with them (shared so both feeds agree)."""
    rng = cfg.rng("api_payloads", "snapshot_delete")
    host = rng.choice(sorted(h["host_id"] for h in universe["hosts"]))
    props = sorted(p["property_id"] for p in universe["properties"] if p["host_id"] == host)
    others = sorted(p["property_id"] for p in universe["properties"] if p["host_id"] != host)
    return {host}, set(props + ([rng.choice(others)] if others else []))


def _snapshot_contract(entity, key, extra_grain) -> dict:
    return {
        "source_system": f"external REST API GET /v1/{entity} (static paginated pages)",
        "file_format": "json: one multiline document per page, records in top-level 'data' array",
        "delivery": "snapshot",
        "grain": f"one record per {key} per snapshot; {extra_grain}",
        "keys": [key],
        "ordering": f"records ordered by {key} ascending across pages (offset pagination, pagination.page 1..n); "
        "within a batch a later page is a later read (meta.extracted_at increases 30 s per page)",
        "timestamp_semantics": "dates as 'YYYY-MM-DD'; meta.extracted_at ISO-8601 UTC with 'Z'; all UTC",
        "delete_semantics": f"complete snapshot per batch: a {key} absent from a batch is deleted (snapshot_delete); "
        "pagination.total_records counts distinct records (duplicates from offset overlap are extra rows)",
    }


# ---------------------------------------------------------------------------------------------- hosts


def _employee(e) -> dict:
    p = synthetic_person("employee", e["employee_id"])
    return {
        "employee_id": e["employee_id"],
        "name": p["name"],
        "role": e["role"],
        "contact": {"email": p["email"], "phone": p["phone"]},
        "country": e["country"],
        "joined_at": e["joined_at"],
        "end_service_date": e["end_service_date"],
        "is_currently_employed": e["is_currently_employed"],
    }


def _host(h, employees, codes, cfg) -> dict:
    p = synthetic_person("host", h["host_id"])
    rng = cfg.rng("api_hosts", "response_stats", str(h["host_id"]))
    own = [c["country_code"] for c in codes if c["country"] == h["country"]]
    all_codes = sorted({c["country_code"] for c in codes if c["country_code"]})
    markets = sorted(set(own) | set(rng.sample(all_codes, rng.randint(1, min(3, len(all_codes)))))) if all_codes else []
    return {
        "host_id": h["host_id"],
        "name": p["name"],
        "is_verified": h["is_verified"],
        "is_active": h["is_active"],
        "rating": _round(h["rating"], 2),
        "country": h["country"],
        "joined_at": h["joined_at"],
        "contact": {"email": p["email"], "phone": p["phone"]},
        "employees": [_employee(e) for e in sorted(employees, key=lambda e: e["employee_id"])],
        "response_stats": {
            m: {"response_rate": round(rng.uniform(0.5, 1.0), 2), "median_response_minutes": rng.randint(5, 720)}
            for m in markets
        },
    }


def generate_hosts(universe: dict, cfg: GenConfig) -> FeedOutput:
    feed, key = "api_hosts", "host_id"
    w = assign_windows(universe)
    deleted, _ = _snapshot_deletes(universe, cfg)
    emps = {}
    for e in universe["employees"]:
        emps.setdefault(e["host_id"], []).append(e)
    source = {
        h[key]: _host(h, emps.get(h[key], []), universe["countries"], cfg)
        for h in sorted(universe["hosts"], key=lambda h: h[key])
    }
    page_size = max(2, ceil(len(source) / 5))
    children = {"employees": lambda r: len(r.get("employees") or [])}
    fb = FeedBuilder(
        feed,
        "HST",
        cfg,
        _snapshot_contract("hosts", key, "employees nested as array (child key employee_id)"),
        notes=[
            "Real columns: samples.wanderbricks.hosts plus employees nested per host (employees.host_id is implied by the parent).",
            "Synthetic: name/email/phone of hosts and employees (common.synthetic_person); email/phone moved into a 'contact' struct.",
            "Synthetic: response_stats map keyed by country_code (keys drawn from the countries table, dynamic per host).",
            "Synthetic from batch 004: profile_url (top-level) and contact.preferred_channel ('email'|'phone', names of the contact fields).",
            "rating rounded to 2 decimals, the float32 value is not published.",
            "response_stats and other maps are inferred as structs by Spark schema inference: declare them as MAP in schema hints.",
            "Expected state = conformed host record (rating as number) after the batch, employees in employee_id order.",
        ],
    )

    def snapshot(n, records, version):
        return _page_docs(universe, n, "/v1/hosts", records, page_size, len({r[key] for r in records}), version)

    # 001 / 002: window-1 hosts, then the full set including window-2 hosts
    b = fb.batch(1, "Initial full snapshot of hosts (window 1)")
    b.schema = {"envelope": ENVELOPE, "record": HOST_V1}
    state1 = {k: v for k, v in source.items() if w.host.get(k, 1) == 1}
    delivered = list(state1.values())
    _add_docs(b, feed, snapshot(1, delivered, "v1"))
    _close(b, key, {}, state1, delivered, children)

    b = fb.batch(2, "Full snapshot including new hosts (window 2)")
    b.schema = {"envelope": ENVELOPE, "record": HOST_V1}
    state2 = dict(source)
    delivered = list(state2.values())
    _add_docs(b, feed, snapshot(2, delivered, "v1"))
    _close(b, key, state1, state2, delivered, children)

    # 003: rating changes, one employee leaves, offset-pagination overlap duplicates a record
    b = fb.batch(3, "Full snapshot with rating changes, an employee leaving, and a page-overlap duplicate")
    b.schema = {"envelope": ENVELOPE, "record": HOST_V1}
    rng = cfg.rng(feed, "updates")
    rated = sorted(k for k, v in source.items() if v["rating"] is not None)
    for k in sorted(rng.sample(rated, max(1, round(len(rated) * 0.15)))):
        r, d = source[k]["rating"], rng.choice([0.1, 0.2, 0.3, 0.4])
        source[k] = {**source[k], "rating": round(r + d if r + d <= 5 else r - d, 2)}
    employed = [
        (k, e["employee_id"]) for k in sorted(source) for e in source[k]["employees"] if e["is_currently_employed"]
    ]
    left = rng.choice(employed) if employed else None
    if left:
        h = copy.deepcopy(source[left[0]])
        for e in h["employees"]:
            if e["employee_id"] == left[1]:
                e["is_currently_employed"], e["end_service_date"] = (
                    False,
                    (delivery_time(universe, 3) - timedelta(hours=1)).date(),
                )
        source[left[0]] = h
    state3 = dict(source)
    delivered = list(state3.values())
    dup = delivered[page_size - 1]
    delivered.insert(page_size, dup)
    names = _add_docs(b, feed, snapshot(3, delivered, "v1"))
    b.add_defect(
        "exact_duplicate",
        f"Offset pagination overlap: host {dup[key]} is the last record of page 1 and repeated as first record of page 2.",
        [dup[key]],
        "Deduplicate by host_id before applying the snapshot; both copies are identical.",
        file=names[1],
    )
    _close(
        b,
        key,
        state2,
        state3,
        delivered,
        children,
        duplicate_rows=1,
        employee_left=[{"host_id": left[0], "employee_id": left[1]}] if left else [],
    )

    # 004: schema evolution and quality problems
    b = fb.batch(
        4, "Full snapshot, API v2: new fields, rating as string, missing field, invalid value, bad pagination metadata"
    )
    b.schema = {"envelope": ENVELOPE, "record": HOST_V2.replace("rating double", "rating string")}
    b.schema_changes = [
        "added top-level field profile_url (string)",
        "added nested field contact.preferred_channel (string)",
        'rating changed from number to string (e.g. "4.3")',
        "meta.api_version v1 -> v2",
    ]
    rng = cfg.rng(feed, "quality")
    bad_rating, no_country = rng.sample(sorted(k for k in source if k not in deleted), 2)
    original_country = source[no_country]["country"]
    for k in sorted(source):
        h = copy.deepcopy(source[k])
        h["contact"]["preferred_channel"] = rng.choice(sorted(h["contact"]))
        h["profile_url"] = f"https://hosts.example.com/h/{k}"
        source[k] = h
    source[no_country]["country"] = None
    delivered = []
    for k in sorted(source):
        r = dict(source[k])
        r["rating"] = "not_rated" if k == bad_rating else (None if r["rating"] is None else str(r["rating"]))
        if k == no_country:
            del r["country"]
        delivered.append(r)
    docs = snapshot(4, delivered, "v2")
    docs[-1]["pagination"].update(total_pages=len(docs) + 1, has_more=True)
    names = _add_docs(b, feed, docs)
    order = [r[key] for r in delivered]
    b.add_defect(
        "type_change_compatible",
        "rating is delivered as a JSON string instead of a number in every record.",
        [],
        "Cast rating to float; values are castable except the invalid_value record below.",
    )
    b.add_defect(
        "invalid_value",
        f'Host {bad_rating} has rating "not_rated" (not castable to float).',
        [bad_rating],
        "Quarantine the record; the host is still in the snapshot, so keep its previous version (not a delete).",
        file=names[order.index(bad_rating) // page_size],
    )
    b.add_defect(
        "missing_field",
        f"Host {no_country} has no 'country' key at all.",
        [no_country],
        "Treat the absent field as null (country = null in the expected state).",
        file=names[order.index(no_country) // page_size],
    )
    b.add_defect(
        "added_column",
        "New top-level profile_url and nested contact.preferred_channel.",
        [],
        "Evolve the schema (addNewColumns / rescued data); no record is rejected.",
    )
    b.add_defect(
        "inconsistent_metadata",
        f"Last page says total_pages={len(docs) + 1} and has_more=true, but only {len(docs)} pages exist. "
        "total_records is correct.",
        [],
        "Do not wait for the missing page: the snapshot is complete (distinct host_id count == total_records). "
        "Log a warning and apply it.",
        file=names[-1],
    )
    state4 = {k: (state3[k] if k == bad_rating else source[k]) for k in source}
    _close(
        b,
        key,
        state3,
        state4,
        delivered,
        children,
        invalid_rows=1,
        note="updates include every host because profile_url/preferred_channel were added to all records",
    )

    # 005: deletes, deactivations, rating back to number, quarantined host recovers
    b = fb.batch(5, "Full snapshot with removed hosts, deactivations and recovery of the 004 invalid rating")
    b.schema = {"envelope": ENVELOPE, "record": HOST_V2}
    b.schema_changes = ["rating back to a JSON number (provider fix)", "country present again for all hosts"]
    for k in deleted:
        del source[k]
    source[no_country] = {**source[no_country], "country": original_country}
    rng = cfg.rng(feed, "deactivate")
    active = sorted(k for k, v in source.items() if v["is_active"] and k != bad_rating)
    off = sorted(rng.sample(active, min(len(active), max(1, round(len(source) * 0.05)))))
    for k in off:
        source[k] = {**source[k], "is_active": False}
    state5 = dict(source)
    delivered = list(state5.values())
    _add_docs(b, feed, snapshot(5, delivered, "v2"))
    b.add_defect(
        "snapshot_delete",
        "Hosts absent from this complete snapshot (their properties are removed from api_properties too).",
        sorted(deleted),
        "Delete (or close the SCD2 row / soft-delete) hosts missing from the snapshot.",
    )
    _close(b, key, state4, state5, delivered, children, deactivated=off, recovered=[bad_rating])
    return fb.build()


# ---------------------------------------------------------------------------------------------- properties


def _property(p, amenities, images) -> dict:
    groups = {}
    for a in amenities:
        groups.setdefault(a["category"] or "uncategorized", []).append(a["amenity_id"])
    return {
        "property_id": p["property_id"],
        "host_id": p["host_id"],
        "title": p["title"],
        "description": p["description"],
        "property_type": p["property_type"],
        "created_at": p["created_at"],
        "location": {
            "destination_id": p["destination_id"],
            "coordinates": {"lat": _round(p["property_latitude"], 6), "lon": _round(p["property_longitude"], 6)},
        },
        "pricing": _pricing(p["base_price"]),
        "capacity": {"max_guests": p["max_guests"], "bedrooms": p["bedrooms"], "bathrooms": p["bathrooms"]},
        "amenities": [{k: a[k] for k in ("amenity_id", "name", "category", "icon")} for a in amenities],
        "amenity_groups": [groups[c] for c in sorted(groups)],
        "attributes": {f"amenity_count.{c}": str(len(groups[c])) for c in sorted(groups)},
        "images": [
            {k: i[k] for k in ("image_id", "url", "sequence", "is_primary", "uploaded_at")}
            for i in sorted(images, key=lambda i: (i["sequence"] is None, i["sequence"] or 0, i["image_id"]))
        ],
    }


def _pricing(base_price) -> dict:
    base = _round(base_price, 2)
    return {"base_price": base, "cleaning_fee": None if base is None else round(base * 0.15, 2)}


def _property_payload(r) -> dict:
    # capacity travels double-encoded; the expected state holds it parsed
    return {
        ("capacity_json" if k == "capacity" else k): (json.dumps(v) if k == "capacity" else v) for k, v in r.items()
    }


def generate_properties(universe: dict, cfg: GenConfig) -> FeedOutput:
    feed, key = "api_properties", "property_id"
    w = assign_windows(universe)
    _, deleted = _snapshot_deletes(universe, cfg)
    amenity = {a["amenity_id"]: a for a in universe["amenities"]}
    ams, imgs = {}, {}
    for pa in sorted(universe["property_amenities"], key=lambda r: (r["property_id"], r["amenity_id"])):
        ams.setdefault(pa["property_id"], []).append(amenity[pa["amenity_id"]])
    for i in universe["property_images"]:
        imgs.setdefault(i["property_id"], []).append(i)
    source = {
        p[key]: _property(p, ams.get(p[key], []), imgs.get(p[key], []))
        for p in sorted(universe["properties"], key=lambda p: p[key])
    }
    page_size = max(2, ceil(len(source) / 5))
    children = {
        "amenities": lambda r: len(r.get("amenities") or []),
        "images": lambda r: len(r.get("images") or []),
        "amenity_group_items": lambda r: sum(len(g) for g in r.get("amenity_groups") or []),
    }
    fb = FeedBuilder(
        feed,
        "PRP",
        cfg,
        _snapshot_contract(
            "properties",
            key,
            "amenities (child key amenity_id), images (child key image_id, positional order = sequence) nested as arrays",
        ),
        notes=[
            "Real columns: properties, amenities via property_amenities, property_images. destination_id and lat/lon live in "
            "location{destination_id, coordinates{lat, lon}}; base_price in pricing; max_guests/bedrooms/bathrooms only inside "
            "the double-encoded string capacity_json.",
            "images are in sequence order (then image_id): preserve the array position with posexplode.",
            "Synthetic: pricing.cleaning_fee (15% of base_price); amenity_groups = amenity_ids grouped by amenity category "
            "(array<array<bigint>>, groups in category order); attributes map 'amenity_count.<category>' -> count as string "
            "(category null -> 'uncategorized').",
            "Synthetic from batch 004: images[].alt_text, review_count (count of non-deleted reviews in the sample).",
            "Synthetic update text: 003 description changes append ' Recently renovated.'.",
            "lat/lon rounded to 6 decimals, base_price to 2.",
            "attributes is inferred as a struct by Spark schema inference: declare it map<string,string> in schema hints.",
            "Expected state = conformed property with capacity parsed into a 'capacity' struct (not capacity_json).",
            "A property deleted in 005 can still be referenced by bookings/reviews/events of other feeds (historical facts).",
        ],
    )

    def snapshot(n, records, version):
        return _page_docs(universe, n, "/v1/properties", records, page_size, len({r[key] for r in records}), version)

    b = fb.batch(1, "Initial full snapshot of properties (window 1)")
    b.schema = {"envelope": ENVELOPE, "record": PROPERTY_V1}
    state1 = {k: v for k, v in source.items() if w.property.get(k, 1) == 1}
    delivered = [_property_payload(r) for r in state1.values()]
    _add_docs(b, feed, snapshot(1, delivered, "v1"))
    _close(b, key, {}, state1, delivered, children)

    b = fb.batch(2, "Full snapshot including new properties (window 2)")
    b.schema = {"envelope": ENVELOPE, "record": PROPERTY_V1}
    state2 = dict(source)
    delivered = [_property_payload(r) for r in state2.values()]
    _add_docs(b, feed, snapshot(2, delivered, "v1"))
    _close(b, key, state1, state2, delivered, children)

    # 003: price and description changes; two page-overlap duplicates, one of them with a newer version
    b = fb.batch(3, "Full snapshot with price/description changes and page-overlap duplicates")
    b.schema = {"envelope": ENVELOPE, "record": PROPERTY_V1}
    keys = sorted(source)
    # after the first overlap insert at page_size, this property sits last on page 2
    shifted = keys[2 * page_size - 2]
    rng = cfg.rng(feed, "updates")
    priced = sorted(set(rng.sample(keys, max(1, round(len(keys) * 0.15)))) | {shifted})
    for k in priced:
        old = source[k]["pricing"]["base_price"] or 100.0
        source[k] = {**source[k], "pricing": _pricing(old * rng.choice([0.85, 0.9, 1.1, 1.15, 1.2]))}
    for k in sorted(rng.sample(keys, max(1, round(len(keys) * 0.1)))):
        source[k] = {**source[k], "description": f"{source[k]['description'] or ''} Recently renovated.".strip()}
    state3 = dict(source)
    delivered = [_property_payload(r) for r in state3.values()]
    exact = delivered[page_size - 1]
    delivered.insert(page_size, exact)
    delivered[2 * page_size - 1] = _property_payload(state2[shifted])
    delivered.insert(2 * page_size, _property_payload(state3[shifted]))
    names = _add_docs(b, feed, snapshot(3, delivered, "v1"))
    b.add_defect(
        "exact_duplicate",
        f"Offset overlap: property {exact[key]} is last on page 1 and first on page 2, identical.",
        [exact[key]],
        "Deduplicate by property_id; copies are identical.",
        file=names[1],
    )
    b.add_defect(
        "duplicate_key",
        f"Offset overlap with a change in between: property {shifted} is last on page 2 with the old price and "
        "first on page 3 with the new price.",
        [shifted],
        "Keep the copy from the later page (higher pagination.page / later meta.extracted_at).",
        file=names[2],
    )
    _close(b, key, state2, state3, delivered, children, duplicate_rows=2, price_changes=len(priced))

    # 004: schema evolution and quality
    b = fb.batch(4, "Full snapshot, API v2: new fields, invalid inner JSON, null vs empty images")
    b.schema = {"envelope": ENVELOPE, "record": PROPERTY_V2}
    b.schema_changes = [
        "added top-level field review_count (bigint)",
        "added nested field images[].alt_text (string)",
        "meta.api_version v1 -> v2",
    ]
    reviews = {}
    for r in universe["reviews"]:
        if not r["is_deleted"]:
            reviews[r["property_id"]] = reviews.get(r["property_id"], 0) + 1
    rng = cfg.rng(feed, "quality")
    bad_json, emptied, nulled = rng.sample(sorted(k for k, v in source.items() if k not in deleted and v["images"]), 3)
    for k in sorted(source):
        p = copy.deepcopy(source[k])
        for pos, img in enumerate(p["images"], 1):
            img["alt_text"] = f"{p['title']} - photo {pos}"
        p["review_count"] = reviews.get(k, 0)
        source[k] = p
    source[emptied]["images"] = []
    source[nulled]["images"] = []
    delivered = []
    for k in sorted(source):
        r = _property_payload(source[k])
        if k == bad_json:
            r["capacity_json"] = r["capacity_json"][:-6]
        if k == nulled:
            r["images"] = None
        delivered.append(r)
    names = _add_docs(b, feed, snapshot(4, delivered, "v2"))

    def file_of(k):
        return names[[r[key] for r in delivered].index(k) // page_size]

    b.add_defect(
        "invalid_inner_json",
        f"Property {bad_json}: capacity_json is a truncated JSON string; the outer page is valid.",
        [bad_json],
        "from_json yields null: quarantine the record and keep its previous version (it is not deleted).",
        file=file_of(bad_json),
    )
    b.add_defect(
        "inconsistent_format",
        f"All images were removed from properties {emptied} and {nulled}; {emptied} sends images: [] and {nulled} "
        "sends images: null.",
        [emptied, nulled],
        "Treat null and [] the same: zero images after this batch (explode_outer keeps the parent).",
        file=None,
    )
    b.add_defect(
        "added_column",
        "New top-level review_count and nested images[].alt_text.",
        [],
        "Evolve the schema; no record is rejected.",
    )
    state4 = {k: (state3[k] if k == bad_json else source[k]) for k in source}
    _close(
        b,
        key,
        state3,
        state4,
        delivered,
        children,
        invalid_rows=1,
        note="updates include every property because review_count/alt_text were added to all records",
    )

    # 005: deletes; the invalid capacity_json recovers
    b = fb.batch(5, "Full snapshot with removed properties and recovery of the 004 invalid inner JSON")
    b.schema = {"envelope": ENVELOPE, "record": PROPERTY_V2}
    for k in deleted:
        del source[k]
    state5 = dict(source)
    delivered = [_property_payload(r) for r in state5.values()]
    _add_docs(b, feed, snapshot(5, delivered, "v2"))
    b.add_defect(
        "snapshot_delete",
        "Properties absent from this complete snapshot (all properties of the deleted host plus one more).",
        sorted(deleted),
        "Delete (or soft-delete / close SCD2 row) properties missing from the snapshot.",
    )
    _close(b, key, state4, state5, delivered, children, recovered=[bad_json])
    return fb.build()


# ---------------------------------------------------------------------------------------------- support logs


def _last_activity(t) -> str:
    return max([m["timestamp"] for m in t["messages"] or [] if m["timestamp"]] + [t["created_at"] or ""])


def _v2(t) -> dict:
    """Provider v2 adds updated_at and messages[].message_id."""
    msgs = (
        None
        if t["messages"] is None
        else [{**m, "message_id": stable_uuid("message", t["ticket_id"], i)} for i, m in enumerate(t["messages"])]
    )
    return {**t, "messages": msgs, "updated_at": _last_activity(t)}


def generate_support_logs(universe: dict, cfg: GenConfig) -> FeedOutput:
    feed, key = "api_customer_support_logs", "ticket_id"
    w = assign_windows(universe)
    tickets = sorted(universe["customer_support_logs"], key=lambda t: (t["created_at"] or "", t[key]))
    msgs = [m for t in tickets for m in t["messages"] or []]
    senders = sorted({m["sender"] for m in msgs if m["sender"] is not None})
    sentiments = sorted({m["sentiment"] for m in msgs if m["sentiment"] is not None})
    if not senders or not sentiments:
        raise ValueError(
            "customer_support_logs has no message sender/sentiment values to derive appended messages from"
        )
    sample_ts = next((m["timestamp"] for m in msgs if m["timestamp"]), tickets[0]["created_at"] or "")
    # appended messages must look like the source's own timestamp strings
    ts_fmt = "%Y-%m-%dT%H:%M:%S" if sample_ts[10:11] == "T" else "%Y-%m-%d %H:%M:%S"

    cut = len(tickets) - int(len(tickets) * NEW_FRACTION)
    window = {t[key]: 2 if i >= cut or w.user.get(t["user_id"], 1) == 2 else 1 for i, t in enumerate(tickets)}
    source = {t[key]: copy.deepcopy(t) for t in tickets}
    orphan = tickets[-1][key]
    rng = cfg.rng(feed, "late")
    w1 = [t[key] for t in tickets if window[t[key]] == 1 and t[key] != orphan]
    late = set(rng.sample(w1, max(1, round(len(w1) * 0.05))))
    page_size = max(2, ceil(len(tickets) / 10))
    children = {"messages": lambda r: len(r.get("messages") or [])}

    def append(k, stamps, rng):
        t = copy.deepcopy(source[k])
        t["messages"] = t["messages"] or []
        for ts in stamps:
            t["messages"].append(
                {
                    "message": f"Follow-up {len(t['messages']) + 1} on ticket {k}",
                    "sender": rng.choice(senders),
                    "sentiment": rng.choice(sentiments),
                    "timestamp": ts.strftime(ts_fmt),
                }
            )
        source[k] = t
        return len(stamps)

    def pages(n, records, version):
        return _page_docs(
            universe,
            n,
            "/v1/support/tickets",
            records,
            page_size,
            len({r[key] for r in records}),
            version,
            {"updated_since": _iso(delivery_time(universe, n - 1))},
        )

    def by_activity(ids):
        return sorted((source[k] for k in ids), key=lambda t: (_last_activity(t), t[key]))

    fb = FeedBuilder(
        feed,
        "CSL",
        cfg,
        {
            "source_system": "external REST API GET /v1/support/tickets?updated_since=... (static paginated pages)",
            "file_format": "json: one multiline document per page, records in top-level 'data' array",
            "delivery": "incremental",
            "grain": "one record per ticket version; messages nested as array<struct> in chronological order",
            "keys": ["ticket_id"],
            "ordering": "records ordered by last activity (latest messages[].timestamp, else created_at) across pages; "
            "messages array order is the conversation order: keep the ordinal (posexplode)",
            "timestamp_semantics": f"created_at, messages[].timestamp and (from 004) updated_at are UTC strings as in the source "
            f"(format {ts_fmt!r}); meta.extracted_at ISO-8601 UTC 'Z'",
            "delete_semantics": "no deletes. A re-sent ticket carries the full message list and replaces the earlier version "
            "(upsert by ticket_id; latest delivery wins = later batch, then later page, then later position)",
        },
        notes=[
            "Real columns: samples.wanderbricks.customer_support_logs unchanged (message text, sender, sentiment as sampled).",
            "Synthetic: messages appended in 003/004 ('Follow-up N on ticket X'), sender/sentiment drawn from the sampled domains, "
            "timestamps between the previous and current delivery.",
            "Synthetic from 004: updated_at (= latest message timestamp) and messages[].message_id (uuid5 of ticket and ordinal).",
            f"Batch 001 = window-1 tickets, 002 = tickets of window-2 users or in the newest {NEW_FRACTION:.0%} by created_at.",
            "Expected state = latest valid version of each ticket, as delivered (fields not yet delivered are absent = null).",
        ],
    )

    b = fb.batch(1, "Historical tickets (window 1), late tickets held back")
    b.schema = {"envelope": ENVELOPE, "record": TICKET_V1}
    state1 = {k: source[k] for k in sorted(source) if window[k] == 1 and k not in late}
    delivered = by_activity(state1)
    _add_docs(b, feed, pages(1, delivered, "v1"))
    _close(b, key, {}, state1, delivered, children)

    b = fb.batch(2, "New tickets (window 2)")
    b.schema = {"envelope": ENVELOPE, "record": TICKET_V1}
    new = [k for k in sorted(source) if window[k] == 2 and k != orphan]
    state2 = {**state1, **{k: source[k] for k in new}}
    delivered = by_activity(new)
    _add_docs(b, feed, pages(2, delivered, "v1"))
    _close(b, key, state1, state2, delivered, children)

    # 003: tickets re-sent with appended messages; one changes while paging, one repeats on a page boundary
    b = fb.batch(3, "Updated tickets (messages appended) with page-overlap duplicates")
    b.schema = {"envelope": ENVELOPE, "record": TICKET_V1}
    rng = cfg.rng(feed, "updates_003")
    lo, hi = delivery_time(universe, 2), delivery_time(universe, 3) - timedelta(hours=1)
    picked = sorted(rng.sample(sorted(state2), min(len(state2), max(page_size + 1, round(len(state2) * 0.2)))))
    moving, others = picked[0], picked[1:]
    appended = append(moving, [lo + timedelta(minutes=1)], rng)
    early = source[moving]
    appended += append(moving, [hi - timedelta(minutes=1)], rng)
    span = int((hi - lo).total_seconds() // 60) - 2
    for k in others:
        appended += append(
            k, sorted(lo + timedelta(minutes=2 + rng.randint(0, span - 2)) for _ in range(rng.randint(1, 2))), rng
        )
    delivered = [early, *by_activity(others), source[moving]]
    exact = delivered[page_size - 1]
    delivered.insert(page_size, exact)
    names = _add_docs(b, feed, pages(3, delivered, "v1"))
    b.add_defect(
        "duplicate_key",
        f"Ticket {moving} got a new message during pagination: first page has the older version, last page the newer one.",
        [moving],
        "Upsert the latest delivery: later page wins (it has one more message).",
        file=names[-1],
    )
    b.add_defect(
        "exact_duplicate",
        f"Offset overlap: ticket {exact[key]} is last on page 1 and first on page 2.",
        [exact[key]],
        "Deduplicate identical copies by ticket_id.",
        file=names[1],
    )
    state3 = {**state2, **{k: source[k] for k in picked}}
    _close(b, key, state2, state3, delivered, children, duplicate_rows=2, messages_appended=appended)

    # 004: v2 schema, more appended messages, an orphan ticket, a truncated page
    b = fb.batch(4, "Updated tickets, API v2 (updated_at, message_id), orphan user, malformed page")
    b.schema = {"envelope": ENVELOPE, "record": TICKET_V2}
    b.schema_changes = [
        "added top-level field updated_at (string)",
        "added nested field messages[].message_id (string)",
        "meta.api_version v1 -> v2",
    ]
    rng = cfg.rng(feed, "updates_004")
    lo, hi = delivery_time(universe, 3), delivery_time(universe, 4) - timedelta(hours=1)
    span = int((hi - lo).total_seconds() // 60) - 2
    picked = sorted(rng.sample(sorted(state3), min(len(state3), max(page_size + 1, round(len(state3) * 0.15)))))
    appended = 0
    for k in picked:
        appended += append(
            k, sorted(lo + timedelta(minutes=1 + rng.randint(0, span)) for _ in range(rng.randint(1, 2))), rng
        )
    for k in picked + [orphan]:
        source[k] = _v2(source[k])
    bad_user = max(u["user_id"] for u in universe["users"]) + 1_000_000
    # orphan keeps its old activity time, so it sorts onto page 1, away from the malformed page
    delivered = [{**source[orphan], "user_id": bad_user}, *by_activity(picked)]
    docs = pages(4, delivered, "v2")
    names = _add_docs(b, feed, docs[:1])
    good = _dump(docs[1])
    broken = _file_name(feed, 4, 2)
    b.add_file(broken, good[: len(good) * 3 // 5], rows=len(docs[1]["data"]), note="truncated JSON")
    names += [broken] + _add_docs(b, feed, docs[2:], first_part=3)
    pending = [r[key] for r in docs[1]["data"]]
    b.add_defect(
        "added_column",
        "New top-level updated_at and nested messages[].message_id in every record.",
        [],
        "Evolve the schema; earlier versions have them null.",
    )
    b.add_defect(
        "orphan_fk",
        f"Ticket {orphan} references user_id {bad_user}, which does not exist.",
        [orphan],
        "Quarantine; not part of the expected state.",
        file=names[0],
    )
    b.add_defect(
        "malformed_file",
        f"{broken} is cut off mid-document (invalid outer JSON).",
        pending,
        "Reject the whole file (corrupt record / bad file); its tickets keep their 003 version until the 005 re-delivery.",
        file=broken,
    )
    state4 = {**state3, **{k: source[k] for k in picked if k not in pending}}
    parsed = [r for d in (docs[:1] + docs[2:]) for r in d["data"]]
    _close(
        b,
        key,
        state3,
        state4,
        parsed,
        children,
        invalid_rows=1,
        records_in_malformed_files=len(pending),
        messages_appended=appended,
    )

    # 005: late tickets with old created_at, plus a valid re-delivery of the malformed 004 page
    b = fb.batch(5, "Late historical tickets and valid re-delivery of the malformed 004 page")
    b.schema = {"envelope": ENVELOPE, "record": TICKET_V2}
    for k in late:
        source[k] = _v2(source[k])
    late_docs = pages(5, by_activity(sorted(late)), "v2")
    names = _add_docs(b, feed, late_docs)
    redelivery = {**docs[1], "meta": {**docs[1]["meta"], "redelivery_of": broken}}
    recovered = _add_docs(b, feed, [redelivery], first_part=len(late_docs) + 1)[0]
    b.add_defect(
        "late_record",
        "Tickets created long ago, delivered only now.",
        sorted(late),
        "Insert normally; do not drop by created_at watermark.",
        file=names[0],
    )
    b.add_defect(
        "redelivery",
        f"{recovered} is the valid version of {broken} (same records, meta.redelivery_of set).",
        pending,
        "Apply as a normal upsert; idempotent if applied again.",
        file=recovered,
    )
    state5 = {**state4, **{k: source[k] for k in sorted(late) + pending}}
    delivered = [r for d in late_docs + [redelivery] for r in d["data"]]
    _close(b, key, state4, state5, delivered, children, late_rows=len(late))
    return fb.build()
