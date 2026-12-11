"""Review provider feed: Parquet incremental upserts with soft-delete tombstones, key review_id.

Every row is a full image of one review version; updated_at orders versions and
is_deleted=true marks a tombstone. Timestamps are Arrow timestamp[us, tz=UTC]
(Parquet isAdjustedToUTC=true, Spark TIMESTAMP) in every batch.
"""

from datetime import timedelta

import pyarrow as pa
import pyarrow.parquet as pq

from .contracts import SOURCE_TABLES
from .feed import FeedBuilder, FeedOutput
from .universe import assign_windows, delivery_time

FEED, CODE = "reviews", "REV"
COLUMNS = list(SOURCE_TABLES["reviews"])
TS = pa.timestamp("us", tz="UTC")
BASE_FIELDS = [
    ("review_id", pa.int64()),
    ("booking_id", pa.int64()),
    ("property_id", pa.int64()),
    ("user_id", pa.int64()),
    ("rating", pa.float64()),
    ("comment", pa.string()),
    ("created_at", TS),
    ("updated_at", TS),
    ("is_deleted", pa.bool_()),
]

CONTRACT = {
    "source_system": "review provider (simulated export of samples.wanderbricks.reviews)",
    "file_format": "parquet (snappy, pyarrow), explicit Arrow schema per file",
    "delivery": "incremental",
    "grain": "one row per review version (full row image, not a partial patch)",
    "keys": ["review_id"],
    "ordering": (
        "no order within or across files of a batch; a batch can hold several versions of one review_id, "
        "and the newest is not always in the last file. Resolve by updated_at; rows with the same review_id "
        "and updated_at are identical duplicates. Rows older than the current version (late) never win."
    ),
    "timestamp_semantics": (
        "created_at/updated_at are UTC instants, Arrow timestamp[us, tz=UTC] in every batch (Spark TIMESTAMP). "
        "updated_at is the version and watermark column. Batch 001/002 keep source timestamps; changes in "
        "batch N>=3 get updated_at between delivery N-1 and N, except late rows, which keep older timestamps."
    ),
    "delete_semantics": (
        "soft delete: a row with is_deleted=true and a newer updated_at is a tombstone; the review is REMOVED "
        "from expected state. Source rows that are already is_deleted=true when first delivered are not inserted."
    ),
}

NOTES = [
    "helpful_votes is synthetic: added in batch 004 (int32 in reviews_004_01, int64 from reviews_004_02 on), "
    "values 0-50; null for reviews never re-delivered after 004. Expected state carries it from batch 004.",
    "Edited comments are synthetic: the source comment plus ' (edited)' (or ' (late edit)' for late rows). "
    "Edited ratings are drawn from the distinct ratings present in the universe.",
    "Valid rating range is [min, max] of the universe ratings; out-of-range defects use min-1 and max+2.",
    "All updated_at values from batch 003 on are synthetic. Orphan booking_id is max(bookings.booking_id)+1000000.",
    "Batch 006 is an extra poisoned batch: rating delivered as string, isolated from the compatible changes of 004.",
]


def _schema(rating=pa.float64(), votes=None) -> pa.Schema:
    fields = [(n, rating if n == "rating" else t) for n, t in BASE_FIELDS]
    if votes is not None:
        fields.append(("helpful_votes", votes))
    return pa.schema(fields)


def _describe(schema: pa.Schema) -> list[str]:
    return [f"{f.name}: {f.type}" for f in schema]


def _parquet(rows: list[dict], schema: pa.Schema) -> bytes:
    sink = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), sink, compression="snappy")
    return sink.getvalue().to_pybytes()


def _add(batch, part: int, rows: list[dict], schema: pa.Schema, note: str = "") -> str:
    name = f"{FEED}_{batch.number:03d}_{part:02d}.parquet"
    return batch.add_file(name, _parquet(rows, schema), len(rows), note)


def _split(rows: list, n: int) -> list[list]:
    size = -(-len(rows) // n)
    return [rows[i : i + size] for i in range(0, len(rows), size)]


def _between(rng, start, end):
    return start + timedelta(seconds=rng.randint(1, int((end - start).total_seconds()) - 1))


def _edit(row: dict, rng, ts, ratings: list, tag: str = "edited") -> dict:
    others = [x for x in ratings if x != row["rating"]] or ratings
    comment = f"{row['comment'] or ''} ({tag})".strip()
    return {**row, "rating": rng.choice(others), "comment": comment, "updated_at": ts}


def _state(b, state: dict, note: str) -> None:
    b.set_expected_state([dict(r) for r in state.values()], ["review_id"], note)


def generate_reviews(universe: dict, cfg) -> FeedOutput:
    windows = assign_windows(universe)
    reviews = sorted(({c: r[c] for c in COLUMNS} for r in universe["reviews"]), key=lambda r: r["review_id"])
    ratings = sorted({r["rating"] for r in reviews if r["rating"] is not None})
    if not ratings:
        raise ValueError("reviews: universe has no non-null ratings")
    lo, hi = ratings[0], ratings[-1]
    orphan_booking = max(b["booking_id"] for b in universe["bookings"]) + 1_000_000
    dt = {n: delivery_time(universe, n) for n in range(1, 7)}
    fb = FeedBuilder(FEED, CODE, cfg, CONTRACT, NOTES)
    base = _schema()
    state = {}  # review_id -> current row; tombstoned reviews removed

    # 001 / 002: source rows as they are, split by their booking's window.
    for n, window in ((1, 1), (2, 2)):
        rows = [r for r in reviews if windows.booking.get(r["booking_id"], 1) == window]
        if not rows:
            raise ValueError(f"reviews: no reviews in window {window}")
        b = fb.batch(n, "historical reviews (window 1)" if n == 1 else "new reviews (window 2)")
        for part, chunk in enumerate(_split(rows, 3 if n == 1 else 2), 1):
            _add(b, part, chunk, base)
        live = [r for r in rows if not r["is_deleted"]]
        state.update((r["review_id"], dict(r)) for r in live)
        b.schema = _describe(base)
        b.expected_changes = {
            "inserts": len(live), "updates": 0, "deletes": 0, "duplicate_rows": 0, "invalid_rows": 0,
            "ignored_source_tombstones": len(rows) - len(live),
        }
        _state(b, state, "source reviews already is_deleted=true are not inserted")

    orig = {r["review_id"]: r for r in reviews}
    live = sorted(state)
    n = len(live)
    n_upd, n_votes, n_del = max(4, n // 10), max(4, n // 10), max(2, n // 20)
    sizes = [n_upd, 1, n_votes, 4, n_del, 4]
    if n < sum(sizes):
        raise ValueError(f"reviews: need at least {sum(sizes)} live reviews after batch 002, got {n}")
    picked, groups = cfg.rng(FEED, "pick").sample(live, sum(sizes)), []
    for s in sizes:
        groups.append(sorted(picked[:s]))
        picked = picked[s:]
    upd, (dup,), votes, bad, dels, poisoned = groups

    # 003: edits, one review with two versions (newer in the earlier file), exact copies across files.
    b = fb.batch(3, "updates and business-key duplicates")
    rng = cfg.rng(FEED, "batch_003")
    edits = [_edit(state[rid], rng, _between(rng, dt[2], dt[3]), ratings) for rid in upd]
    t_old = _between(rng, dt[2], dt[3] - timedelta(hours=2))
    d_old = _edit(state[dup], rng, t_old, ratings)
    d_new = _edit(state[dup], rng, t_old + timedelta(seconds=rng.randint(60, 3600)), ratings)
    half = len(edits) // 2
    copies = edits[: min(half, max(2, n_upd // 4))]
    f1 = _add(b, 1, edits[:half] + [d_new], base)
    f2 = _add(b, 2, edits[half:] + [d_old] + copies, base, "contains exact copies of rows in reviews_003_01")
    b.add_defect(
        "exact_duplicate", f"identical rows (same review_id, updated_at and values) delivered in {f1} and {f2}",
        [r["review_id"] for r in copies], "deduplicate on (review_id, updated_at); apply each version once", file=f2,
    )
    b.add_defect(
        "duplicate_key", f"two versions of one review in this batch; the newer is in {f1}, the older in {f2}",
        [dup], "keep the row with the greatest updated_at; file order must not decide", file=f2,
    )
    state.update((r["review_id"], r) for r in edits + [d_new])
    b.schema = _describe(base)
    b.expected_changes = {
        "inserts": 0, "updates": n_upd + 1, "deletes": 0, "duplicate_rows": len(copies), "superseded_rows": 1,
        "invalid_rows": 0,
    }
    _state(b, state, "latest updated_at per review_id")

    # 004: compatible evolution (new column, int32 -> int64 widening) plus invalid rows.
    b = fb.batch(4, "compatible schema evolution and quality problems")
    rng = cfg.rng(FEED, "batch_004")
    for r in state.values():
        r.setdefault("helpful_votes", None)

    def voted(rid):
        return {**_edit(state[rid], rng, _between(rng, dt[3], dt[4]), ratings), "helpful_votes": rng.randint(0, 50)}

    vote_rows = [voted(rid) for rid in votes]
    intended = {rid: voted(rid) for rid in bad}
    b_lo, b_hi, b_null, b_orphan = bad
    broken = [
        {**intended[b_lo], "rating": lo - 1},
        {**intended[b_hi], "rating": hi + 2},
        {**intended[b_null], "review_id": None},
        {**intended[b_orphan], "booking_id": orphan_booking},
    ]
    s32, s64 = _schema(votes=pa.int32()), _schema(votes=pa.int64())
    half = len(vote_rows) // 2
    f1 = _add(b, 1, vote_rows[:half] + broken[:2], s32, "helpful_votes int32")
    f2 = _add(b, 2, vote_rows[half:] + broken[2:], s64, "helpful_votes int64")
    b.add_defect(
        "added_column", "new nullable column helpful_votes (synthetic) at the end of the schema", [],
        "evolve the schema (add column); earlier rows get null", file=f1,
    )
    b.add_defect(
        "type_change_compatible", f"helpful_votes is int32 in {f1} and int64 in {f2}", [],
        "widen helpful_votes to bigint; no rows lost", file=f2,
    )
    quarantine = "quarantine the row; the current version of the review stays; corrected in batch 005"
    lo_id = b.add_defect("invalid_value", f"rating {lo - 1} below range [{lo}, {hi}]", [b_lo], quarantine, file=f1)
    hi_id = b.add_defect("invalid_value", f"rating {hi + 2} above range [{lo}, {hi}]", [b_hi], quarantine, file=f1)
    null_id = b.add_defect(
        "null_required", f"review_id is null (intended update of review {b_null})",
        [{"review_id": None, "booking_id": intended[b_null]["booking_id"]}], quarantine, file=f2,
    )
    orphan_id = b.add_defect(
        "orphan_fk", f"booking_id {orphan_booking} does not exist in bookings", [b_orphan], quarantine, file=f2,
    )
    state.update((r["review_id"], r) for r in vote_rows)
    b.schema = {f1: _describe(s32), f2: _describe(s64)}
    b.schema_changes = [
        "added column helpful_votes (synthetic, nullable)",
        f"helpful_votes int32 in {f1} widened to int64 in {f2} (compatible)",
    ]
    b.expected_changes = {
        "inserts": 0, "updates": len(vote_rows), "deletes": 0, "duplicate_rows": 0, "invalid_rows": len(broken),
    }
    _state(b, state, "invalid rows quarantined; helpful_votes null where never delivered")

    # 005: late rows (older than current, must lose), tombstones, corrected re-delivery of 004's invalid rows.
    b = fb.batch(5, "late updates, tombstones and recovery")
    rng = cfg.rng(FEED, "batch_005")
    late_ids = upd[: max(2, n_upd // 2)]
    late = [
        {**_edit(orig[rid], rng, _between(rng, orig[rid]["updated_at"], state[rid]["updated_at"]), ratings,
                 "late edit"), "helpful_votes": None}
        for rid in late_ids
    ]
    tombs = [{**state[rid], "is_deleted": True, "updated_at": _between(rng, dt[4], dt[5])} for rid in dels]
    recovery = [{**intended[rid], "updated_at": _between(rng, dt[4], dt[5])} for rid in bad]
    f1 = _add(b, 1, late + tombs, s64)
    f2 = _add(b, 2, recovery, s64, "corrected re-delivery of batch 004 invalid rows")
    b.add_defect(
        "late_record", "updated_at older than the current version of the review (from batch 003)", late_ids,
        "ignore: the newer current version must win", file=f1,
    )
    b.add_defect(
        "tombstone", "is_deleted=true with a newer updated_at", dels, "remove the review from current state", file=f1,
    )
    b.add_defect(
        "recovery", f"corrected versions of {lo_id}, {hi_id}, {null_id}, {orphan_id} with newer updated_at", bad,
        "apply as normal updates; quarantined rows from batch 004 are resolved", file=f2,
    )
    for r in tombs:
        del state[r["review_id"]]
    state.update((r["review_id"], r) for r in recovery)
    b.schema = _describe(s64)
    b.expected_changes = {
        "inserts": 0, "updates": len(recovery), "deletes": len(tombs), "duplicate_rows": 0, "invalid_rows": 0,
        "late_rows": len(late),
    }
    _state(b, state, "tombstoned reviews removed; late rows ignored")

    # 006: incompatible type change on its own: rating as string.
    b = fb.batch(6, "incompatible type change (rating as string)")
    rng = cfg.rng(FEED, "batch_006")
    edits = [_edit(state[rid], rng, _between(rng, dt[5], dt[6]), ratings) for rid in poisoned]
    rows = [{**r, "rating": str(r["rating"])} for r in edits[:-1]] + [{**edits[-1], "rating": "five"}]
    s_str = _schema(rating=pa.string(), votes=pa.int64())
    f1 = _add(b, 1, rows[:2], s_str)
    f2 = _add(b, 2, rows[2:], s_str)
    b.add_defect(
        "type_change_incompatible", "rating is string instead of double in every file of this batch",
        [r["review_id"] for r in rows],
        "do not let the batch change the rating type: rescue the value (e.g. _rescued_data), cast numeric "
        "strings to double and apply them; rows that do not cast are quarantined", file=f1,
    )
    b.add_defect(
        "invalid_value", "rating 'five' cannot be cast to double", [poisoned[-1]],
        "quarantine the row; the current version stays", file=f2,
    )
    state.update((r["review_id"], r) for r in edits[:-1])
    b.schema = _describe(s_str)
    b.schema_changes = ["rating double -> string (incompatible)"]
    b.expected_changes = {"inserts": 0, "updates": len(edits) - 1, "deletes": 0, "duplicate_rows": 0, "invalid_rows": 1}
    _state(b, state, "numeric rating strings cast to double and applied; 'five' quarantined")

    return fb.build()
