"""CSV feeds: payments (incremental upserts, provider files) and destinations (full reference snapshots).

Both are written with Python's csv module: UTF-8, header row, comma delimiter, RFC4180 quoting
(fields with comma/quote/newline are quoted, embedded quotes doubled), LF line endings.
"""

import csv
import io
from datetime import datetime, timedelta

from .common import fmt_ts
from .config import GenConfig
from .contracts import SOURCE_TABLES
from .feed import FeedBuilder, FeedOutput
from .universe import assign_windows, delivery_time, simulation_anchor

PAY_COLS = [*SOURCE_TABLES["payments"], "last_modified_at", "statement_descriptor"]
PAY_COLS_004 = PAY_COLS + ["currency"]
PAY_COLS_004_REORDERED = [
    "payment_id", "last_modified_at", "status", "amount", "currency",
    "booking_id", "payment_method", "payment_date", "statement_descriptor",
]
PAY_TYPES = {**SOURCE_TABLES["payments"], "last_modified_at": "timestamp", "statement_descriptor": "string", "currency": "string"}
# Synthetic: the source has no currency. One constant value keeps amounts comparable across batches.
CURRENCY = "USD"

DST_COLS = list(SOURCE_TABLES["destinations"])
DST_COLS_004 = DST_COLS + ["country_code", "continent"]
DST_TYPES = {**SOURCE_TABLES["destinations"], **SOURCE_TABLES["countries"]}

TS_FORMAT = "yyyy-MM-dd HH:mm:ss"
CSV_DIALECT = {"header": True, "delimiter": ",", "quote": '"', "escape": '"', "encoding": "UTF-8", "line_terminator": "LF"}


def _cell(v):
    return fmt_ts(v) if isinstance(v, datetime) else v


def _csv(columns: list[str], rows: list[dict]) -> tuple[bytes, int]:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(columns)
    for r in rows:
        w.writerow([_cell(r.get(c)) for c in columns])
    return buf.getvalue().encode("utf-8"), len(rows)


def _schema(columns, types, null_markers, timestamp_formats=None, **extra) -> dict:
    out = {"columns": [[c, types[c]] for c in columns], **CSV_DIALECT, "null_markers": null_markers}
    if timestamp_formats:
        out["timestamp_formats"] = timestamp_formats
    return {**out, **extra}


def _chunks(rows: list, n: int) -> list[list]:
    return [rows[i * len(rows) // n:(i + 1) * len(rows) // n] for i in range(n)]


def _between(rng, lo: datetime, hi: datetime) -> datetime:
    return lo + timedelta(seconds=rng.randint(1, int((hi - lo).total_seconds()) - 1))


def _append(text, sep: str, extra: str) -> str:
    return f"{text}{sep}{extra}" if text else extra


def _diff(prev: dict, cur: dict) -> dict:
    # A column added as null is not a change; a column added with values is.
    def norm(r):
        return {k: v for k, v in r.items() if v is not None}

    return {
        "inserts": sum(1 for k in cur if k not in prev),
        "updates": sum(1 for k in cur if k in prev and norm(cur[k]) != norm(prev[k])),
        "deletes": sum(1 for k in prev if k not in cur),
    }


# --------------------------------------------------------------------------- payments


def generate_payments(universe: dict, cfg: GenConfig) -> FeedOutput:
    win = assign_windows(universe)
    anchor = simulation_anchor(universe)
    d = {n: delivery_time(universe, n) for n in range(1, 6)}
    bookings = {b["booking_id"]: b for b in universe["bookings"]}
    props = {p["property_id"]: p for p in universe["properties"]}
    dests = {x["destination_id"]: x for x in universe["destinations"]}
    statuses = sorted({p["status"] for p in universe["payments"] if p["status"] is not None})

    def descriptor(booking_id):
        prop = props.get(bookings[booking_id]["property_id"], {})
        city = dests.get(prop.get("destination_id"), {}).get("destination") or ""
        return f'WANDERBRICKS*{booking_id} "{prop.get("title") or ""}", {city}'

    def new_status(rng, current):
        alts = [s for s in statuses if s != current]
        return rng.choice(alts) if alts else current

    base = []
    for p in sorted(universe["payments"], key=lambda p: p["payment_id"]):
        # Files carry whole seconds, so the model does too.
        paid = p["payment_date"].replace(microsecond=0) if p["payment_date"] else None
        base.append({**p, "payment_date": paid, "last_modified_at": paid or anchor,
                     "statement_descriptor": descriptor(p["booking_id"])})

    def by_ts(rows):
        return sorted(rows, key=lambda r: (r["last_modified_at"], r["payment_id"]))

    fb = FeedBuilder(
        "payments", "PAY", cfg,
        contract={
            "source_system": "external payment provider (simulated file drop)",
            "file_format": "csv",
            "delivery": "incremental",
            "grain": "one row per payment version; a version is (payment_id, last_modified_at)",
            "keys": ["payment_id"],
            "ordering": "No order across files or batches. Current version per payment_id = max(last_modified_at). "
                        "Rows with equal payment_id and last_modified_at are the same version (duplicates).",
            "timestamp_semantics": f"UTC, format {TS_FORMAT} except documented batch 004 defects. payment_date = when the "
                                   "payment happened (business time). last_modified_at = when the provider last changed "
                                   "the record. Late records keep their old timestamps.",
            "delete_semantics": "No hard deletes. Payments are never removed by the provider; failures and cancellations "
                                "arrive as status updates. Absence of a payment_id from a file means no change.",
        },
        notes=[
            "Real source columns: payment_id, booking_id, amount, payment_method, status, payment_date.",
            ("SYNTHETIC last_modified_at: provider change timestamp needed for upserts. Equals payment_date for the "
            "original version (simulation anchor if payment_date is null); later versions get times between deliveries."),
            ("SYNTHETIC statement_descriptor: 'WANDERBRICKS*<booking_id> \"<property title>\", <destination>'. Always "
            "contains a comma and quotes, so every row has a quoted field with doubled quotes."),
            f"SYNTHETIC currency (from batch 004): constant {CURRENCY!r} when present; null for rows delivered before 004.",
            ("Status updates move a payment to another status observed in the sampled data. If the data has only one "
            "status, an update changes last_modified_at only."),
            ("CSV quoting is RFC4180: the escape character for quotes is '\"' (Spark's default escape is '\\', so set "
            "escape='\"' when reading)."),
            ("Late payments: a few window-1 payments are held back from batch 001 and delivered in 005 with their "
            "original payment_date and last_modified_at."),
        ],
    )

    w1 = [r for r in base if win.booking[r["booking_id"]] == 1]
    w2 = [r for r in base if win.booking[r["booking_id"]] == 2]
    rng = cfg.rng("payments", "late")
    late = rng.sample(w1, max(1, len(w1) // 30))
    late_ids = {r["payment_id"] for r in late}
    hist = [r for r in w1 if r["payment_id"] not in late_ids]
    state: dict = {}

    def finish(b, prev, **counts):
        b.expected_changes = {**_diff(prev, state), "duplicate_rows": 0, "invalid_rows": 0, **counts}
        b.set_expected_state(list(state.values()), ["payment_id"],
                             note="current version per payment_id after applying this batch; invalid rows quarantined")

    # 001 historical baseline: clean apart from quoted descriptors and genuine nulls
    b = fb.batch(1, "Historical load: payments of window-1 bookings (baseline for COPY INTO).")
    for i, chunk in enumerate(_chunks(by_ts(hist), 3), 1):
        b.add_file(f"payments_001_{i:02d}.csv", *_csv(PAY_COLS, chunk))
    b.schema = _schema(PAY_COLS, PAY_TYPES, ["empty field"], [TS_FORMAT])
    prev, state = dict(state), {**state, **{r["payment_id"]: dict(r) for r in hist}}
    finish(b, prev)

    # 002 new payments
    b = fb.batch(2, "New payments of window-2 bookings.")
    for i, chunk in enumerate(_chunks(by_ts(w2), 2), 1):
        b.add_file(f"payments_002_{i:02d}.csv", *_csv(PAY_COLS, chunk))
    b.schema = _schema(PAY_COLS, PAY_TYPES, ["empty field"], [TS_FORMAT])
    prev, state = dict(state), {**state, **{r["payment_id"]: dict(r) for r in w2}}
    finish(b, prev)

    # 003 status updates + exact duplicates in one file + unchanged re-delivery under a new file name
    b = fb.batch(3, "Status updates with newer last_modified_at; exact duplicates; unchanged re-delivery of 001 rows.")
    rng = cfg.rng("payments", "batch_003")
    upd_ids = sorted(rng.sample(sorted(state), max(2, len(state) // 10)))
    updates = [{**state[k], "status": new_status(rng, state[k]["status"]), "last_modified_at": _between(rng, d[2], d[3])}
               for k in upd_ids]
    dup_rows = rng.sample(updates, 2)
    f1 = b.add_file("payments_003_01.csv", *_csv(PAY_COLS, by_ts(updates + dup_rows)))
    red_ids = sorted(rng.sample([r["payment_id"] for r in hist if r["payment_id"] not in upd_ids], max(2, len(hist) // 20)))
    f2 = b.add_file("payments_003_02.csv", *_csv(PAY_COLS, by_ts([state[k] for k in red_ids])),
                    note="re-delivery of batch 001 rows, unchanged")
    b.add_defect("exact_duplicate", f"{len(dup_rows)} update rows appear twice, byte-identical, in the same file.",
                 sorted(r["payment_id"] for r in dup_rows), "Drop exact duplicates; each version counts once.", file=f1)
    b.add_defect("duplicate_key", "Rows already delivered in batch 001 re-sent unchanged (same payment_id and "
                 "last_modified_at) under a new file name, so file-level idempotency (COPY INTO) loads them again.",
                 red_ids, "Detect by (payment_id, last_modified_at); the upsert must be a no-op.", file=f2)
    b.schema = _schema(PAY_COLS, PAY_TYPES, ["empty field"], [TS_FORMAT])
    prev, state = dict(state), {**state, **{r["payment_id"]: r for r in updates}}
    finish(b, prev, duplicate_rows=len(dup_rows) + len(red_ids),
           exact_duplicate_rows=len(dup_rows), redelivered_unchanged_rows=len(red_ids))

    # 004 schema evolution + quality problems. Every row is a newer version of an existing payment.
    b = fb.batch(4, "Added currency column, column reorder, status updates with format defects, invalid versions.")
    rng = cfg.rng("payments", "batch_004")
    state = {k: {**r, "currency": r.get("currency")} for k, r in state.items()}
    picks = rng.sample(sorted(k for k, r in state.items() if r["payment_date"] and r["amount"]), max(6, len(state) // 10) + 7)
    valid = [{**state[k], "status": new_status(rng, state[k]["status"]),
              "last_modified_at": _between(rng, d[3], d[4]), "currency": CURRENCY} for k in picks[:-7]]
    fixed = [{**state[k], "status": new_status(rng, state[k]["status"]), "currency": CURRENCY} for k in picks[-7:]]
    delivered = {r["payment_id"]: dict(r, last_modified_at=_between(rng, d[3], d[4])) for r in fixed}
    out_valid = [dict(r) for r in valid]
    out_valid[0]["payment_date"] = out_valid[0]["payment_date"].strftime("%Y-%m-%dT%H:%M:%SZ")
    out_valid[1]["payment_date"] = out_valid[1]["payment_date"].strftime("%Y-%m-%dT%H:%M:%SZ")
    out_valid[2]["payment_date"] = out_valid[2]["payment_date"].strftime("%d/%m/%Y %H:%M:%S")
    out_valid[3]["currency"], valid[3]["currency"] = "NULL", None
    out_valid[4]["currency"], valid[4]["currency"] = "\\N", None
    inv = [r["payment_id"] for r in fixed]
    delivered[inv[0]]["amount"] = -delivered[inv[0]]["amount"]
    delivered[inv[1]]["amount"] = f"{delivered[inv[1]]['amount']:.2f}".replace(".", ",")
    delivered[inv[2]]["amount"] = None
    delivered[inv[3]]["booking_id"] = None
    delivered[inv[4]]["booking_id"] = "NULL"
    delivered[inv[5]]["booking_id"] = "\\N"
    delivered[inv[6]]["booking_id"] = orphan = max(bookings) + 1000
    f1 = b.add_file("payments_004_01.csv", *_csv(PAY_COLS_004, by_ts(out_valid[:3] + out_valid[5::2])),
                    note="original column order + currency appended")
    f2 = b.add_file("payments_004_02.csv", *_csv(PAY_COLS_004_REORDERED,
                                                   by_ts(out_valid[3:5] + out_valid[6::2] + list(delivered.values()))),
                    note="columns reordered")
    b.add_defect("added_column", "New nullable string column currency (synthetic) in both files.", [],
                 "Evolve the schema (add currency); rows from earlier batches keep currency null.")
    b.add_defect("column_reorder", f"{f2} has the same columns as {f1} in a different order.", [],
                 "Map columns by header name, not by position.", file=f2)
    b.add_defect("inconsistent_format", "payment_date written as yyyy-MM-dd'T'HH:mm:ss'Z' (UTC).",
                 [r["payment_id"] for r in valid[:2]], f"Valid row: parse this pattern as well as {TS_FORMAT}.", file=f1)
    b.add_defect("inconsistent_format", "payment_date written as dd/MM/yyyy HH:mm:ss (UTC, day first).",
                 [valid[2]["payment_id"]], f"Valid row: parse this pattern as well as {TS_FORMAT}.", file=f1)
    b.add_defect("inconsistent_format", "currency null written as literal NULL and as \\N.",
                 [r["payment_id"] for r in valid[3:5]], "Treat 'NULL' and '\\N' as null; row is valid.", file=f2)
    quarantine = "Quarantine the row; the previous valid version stays current. Corrected in batch 005."
    b.add_defect("invalid_value", "Negative amount.", [inv[0]], quarantine, file=f2)
    b.add_defect("invalid_value", "Amount with decimal comma (non-numeric for decimal(15,4)), quoted.", [inv[1]],
                 quarantine, file=f2)
    b.add_defect("null_required", "Empty amount.", [inv[2]], quarantine, file=f2)
    b.add_defect("null_required", "Null booking_id in three spellings: empty field, literal NULL, literal \\N.",
                 inv[3:6], quarantine, file=f2)
    b.add_defect("orphan_fk", f"booking_id {orphan} does not exist in bookings.", [inv[6]], quarantine, file=f2)
    b.schema = _schema(PAY_COLS_004, PAY_TYPES, ["empty field", "NULL", "\\N"],
                       [TS_FORMAT, "yyyy-MM-dd'T'HH:mm:ss'Z'", "dd/MM/yyyy HH:mm:ss"],
                       columns_by_file={f1: PAY_COLS_004, f2: PAY_COLS_004_REORDERED})
    b.schema_changes = ["added column currency (string, nullable)", f"{f2}: column order changed",
                        "null markers NULL and \\N appear besides the empty field",
                        "two extra payment_date formats appear"]
    prev, state = dict(state), {**state, **{r["payment_id"]: r for r in valid}}
    invalid_ids = b.defects[-5:]
    finish(b, prev, invalid_rows=len(fixed))

    # 005 late payments + corrected re-delivery of the 004 invalid versions. No deletes for payments.
    b = fb.batch(5, "Late payments (old payment_date) and corrected re-delivery of batch 004 invalid rows "
                    f"({', '.join(x['defect_id'] for x in invalid_ids)}).")
    rng = cfg.rng("payments", "batch_005")
    late_rows = [{**r, "currency": CURRENCY} for r in late]
    corrections = [{**r, "last_modified_at": _between(rng, d[4], d[5])} for r in fixed]
    f1 = b.add_file("payments_005_01.csv", *_csv(PAY_COLS_004, by_ts(late_rows)), note="late payments")
    b.add_file("payments_005_02.csv", *_csv(PAY_COLS_004, by_ts(corrections)), note="corrections of batch 004 rows")
    b.add_defect("late_record", "Payments of window-1 bookings first delivered now; payment_date and last_modified_at "
                 "are older than everything delivered since batch 001.", sorted(late_ids),
                 "Insert them. A watermark on last_modified_at would skip them; pick up new files, not new timestamps.",
                 file=f1)
    b.schema = _schema(PAY_COLS_004, PAY_TYPES, ["empty field"], [TS_FORMAT])
    b.schema_changes = ["column order back to the original order with currency appended",
                        "null marker back to the empty field only", f"timestamps back to {TS_FORMAT} only"]
    prev, state = dict(state), {**state, **{r["payment_id"]: r for r in late_rows + corrections}}
    finish(b, prev, recovered_rows=len(corrections), late_rows=len(late_rows))
    return fb.build()


# --------------------------------------------------------------------------- destinations


def generate_destinations(universe: dict, cfg: GenConfig) -> FeedOutput:
    win = assign_windows(universe)
    referenced = {p["destination_id"] for p in universe["properties"]}
    countries = {c["country"]: c for c in universe["countries"]}
    truth = {r["destination_id"]: dict(r) for r in universe["destinations"]}
    ids = sorted(truth)

    rng = cfg.rng("destinations", "selection")
    unref = [i for i in ids if i not in referenced]
    rng.shuffle(unref)
    n_del = min(3, len(unref) // 2)
    deleted = sorted(unref[:n_del])
    # Window-2 destinations are usually rare; unreferenced ones can arrive late without breaking any reference.
    new_ids = {i for i in ids if win.destination[i] == 2} or set(unref[n_del:n_del + max(1, len(unref) // 4)])
    stable = [i for i in ids if i not in deleted]

    fb = FeedBuilder(
        "destinations", "DST", cfg,
        contract={
            "source_system": "reference data provider (simulated file drop)",
            "file_format": "csv",
            "delivery": "snapshot",
            "grain": "one row per destination; each batch is the complete set of destinations",
            "keys": ["destination_id"],
            "ordering": "Rows sorted by destination_id and split into two files per batch; the snapshot is the union "
                        "of all files in the batch directory.",
            "timestamp_semantics": "No timestamp columns. A snapshot is effective at its delivery time "
                                   "(schema.snapshot_delivered_at, UTC), known only from batch order / file arrival.",
            "delete_semantics": "Absence from a snapshot = deletion. Exception: keys whose rows are quarantined in a "
                                "batch are present, so they keep their previous version and are not deleted.",
        },
        notes=[
            ("Real source columns: destination_id, destination, country, state_or_province, state_or_province_code, "
            "description. country_code and continent (from batch 004) come from the real countries table joined on "
            "country (left join: null when the names do not match)."),
            "SYNTHETIC: description edits in 003 and 004 (appended text) and the duplicate/quality rows listed as defects.",
            ("Batch 002 adds window-2 destinations; when the sample has none, it adds some destinations not referenced "
            "by any sampled property instead."),
            "Snapshot deletes in 005 only remove destinations not referenced by any sampled property.",
            ("CSV quoting is RFC4180 (escape '\"'); batch 004 contains a quoted field with an embedded newline, so "
            "read with multiLine=true."),
        ],
    )

    expected: dict = {}

    def add_parts(b, rows, columns):
        # Split by key so duplicate rows of one key stay in the same file.
        keys = sorted({r["destination_id"] for r in rows})
        cut = keys[len(keys) // 2]
        names = []
        for i, part in enumerate(([r for r in rows if r["destination_id"] < cut],
                                  [r for r in rows if r["destination_id"] >= cut]), 1):
            names.append(b.add_file(f"destinations_{b.number:03d}_{i:02d}.csv", *_csv(columns, part)))
        return lambda key: names[0] if key < cut else names[1]

    def finish(b, present, quarantined=(), **counts):
        nonlocal expected
        prev = expected
        expected = {i: dict(truth[i]) for i in present}
        for i in quarantined:
            expected[i] = {**dict.fromkeys(truth[i]), **prev[i]}
        b.expected_changes = {**_diff(prev, expected), "duplicate_rows": 0, "invalid_rows": 0, **counts}
        b.set_expected_state(list(expected.values()), ["destination_id"],
                             note="snapshot as materialized; quarantined keys keep their previous version")

    def schema(b, columns):
        return _schema(columns, DST_TYPES, ["empty field"], snapshot_delivered_at=delivery_time(universe, b.number))

    b = fb.batch(1, "Full snapshot of window-1 destinations.")
    present = [i for i in ids if i not in new_ids]
    add_parts(b, [truth[i] for i in present], DST_COLS)
    b.schema = schema(b, DST_COLS)
    finish(b, present)

    b = fb.batch(2, f"Full snapshot adding {len(new_ids)} new destinations.")
    add_parts(b, [truth[i] for i in ids], DST_COLS)
    b.schema = schema(b, DST_COLS)
    finish(b, ids)

    b = fb.batch(3, "Full snapshot with changed descriptions, one exact duplicate row and one conflicting duplicate key.")
    rng = cfg.rng("destinations", "batch_003")
    picks = rng.sample(stable, max(1, len(stable) // 10) + 2)
    changed, dup, conflict = sorted(picks[:-2]), picks[-2], picks[-1]
    for i in changed:
        truth[i]["description"] = _append(truth[i]["description"], " ",
                                          'Updated: now featuring "local favourites", night markets and guided tours.')
    rows = []
    for i in ids:
        if i == conflict:
            desc = truth[i]["description"]
            rows += [{**truth[i], "description": _append(desc, " ", "Revised by provider.")},
                     {**truth[i], "description": _append(desc, " ", "Revised by provider (draft).")}]
        else:
            rows += [truth[i]] * (2 if i == dup else 1)
    file_of = add_parts(b, rows, DST_COLS)
    b.add_defect("exact_duplicate", "Same destination row twice, identical.", [dup],
                 "Drop the exact duplicate.", file=file_of(dup))
    b.add_defect("duplicate_key", "Two rows for one destination_id with different descriptions.", [conflict],
                 "No rule can pick a winner: quarantine both rows and keep the previous version (not a delete).",
                 file=file_of(conflict))
    b.schema = schema(b, DST_COLS)
    finish(b, ids, quarantined=[conflict], duplicate_rows=2, exact_duplicate_rows=1, conflicting_key_rows=2,
           invalid_rows=2)

    b = fb.batch(4, "Full snapshot with added country_code/continent and quality problems.")
    rng = cfg.rng("destinations", "batch_004")
    for i in ids:
        c = countries.get(truth[i]["country"], {})
        truth[i].update(country_code=c.get("country_code"), continent=c.get("continent"))
    casing_pool = [i for i in stable if (c := truth[i]["country"]) and c.upper() != c and c.lower() != c]
    casing = sorted(rng.sample(casing_pool, min(2, len(casing_pool))))
    null_name, multiline = rng.sample([i for i in stable if i not in casing], 2)
    truth[multiline]["description"] = _append(truth[multiline]["description"], "\n",
                                              'Getting there: regional trains, buses and "park & ride".')
    rows = []
    for i in ids:
        r = dict(truth[i])
        if i == null_name:
            r["destination"] = None
        if i in casing:
            r["country"] = r["country"].upper() if i == casing[0] else r["country"].lower()
        rows.append(r)
    file_of = add_parts(b, rows, DST_COLS_004)
    b.add_defect("added_column", "New columns country_code and continent (from the countries table).", [],
                 "Evolve the schema; previous rows have them null until rematerialized from this snapshot.")
    b.add_defect("null_required", "Null destination name.", [null_name],
                 "Quarantine the row; keep the previous version (the key is present, so not a delete). "
                 "Corrected in batch 005.", file=file_of(null_name))
    for i in casing:
        b.add_defect("inconsistent_format", f"country written as {next(r for r in rows if r['destination_id'] == i)['country']!r} "
                     f"instead of {truth[i]['country']!r}.", [i],
                     "Normalize to the canonical country spelling (countries table); row is valid.", file=file_of(i))
    b.add_defect("multiline_value", "Quoted description containing an embedded newline.", [multiline],
                 "Valid row: read with multiLine=true; keep the newline in the description.", file=file_of(multiline))
    b.schema = schema(b, DST_COLS_004)
    b.schema_changes = ["added columns country_code (string) and continent (string)"]
    finish(b, ids, quarantined=[null_name], invalid_rows=1)

    b = fb.batch(5, f"Full snapshot: {len(deleted)} unreferenced destinations removed, batch 004 problems corrected.")
    add_parts(b, [truth[i] for i in stable], DST_COLS_004)
    if deleted:
        b.add_defect("snapshot_delete", "Destinations absent from this snapshot; no property in the sample references "
                     "them.", deleted, "Delete them (or mark them deleted) in the current state.")
    b.schema = schema(b, DST_COLS_004)
    finish(b, stable, recovered_rows=1)
    return fb.build()
