"""Azure SQL Database operational source: users, bookings, booking_updates delivered as T-SQL scripts.

Every script is one transaction guarded by wanderbricks_src.applied_batches, so scripts apply
strictly in order and never twice. There are no GO separators: each script is a single batch, so it
runs the same in sqlcmd, VS Code and the portal query editor. How to run them: source_init/AZURE_SQL.md.
"""

from datetime import date, datetime, timedelta
from decimal import Decimal

from .common import synthetic_person
from .config import GenConfig
from .contracts import SOURCE_TABLES
from .feed import FeedBuilder, FeedOutput
from .universe import assign_windows, delivery_time

FEED, CODE = "azure_sql", "SQL"
SCHEMA = "wanderbricks_src"
TABLES = ("users", "bookings", "booking_updates")
PK = {"users": "user_id", "bookings": "booking_id", "booking_updates": "booking_update_id"}
COLUMNS = {
    "users": list(SOURCE_TABLES["users"]) + ["updated_at"],  # users has no updated_at in the source
    "bookings": list(SOURCE_TABLES["bookings"]),
    "booking_updates": list(SOURCE_TABLES["booking_updates"]),
}
NOT_NULL = {"users": {"updated_at"}, "bookings": {"user_id", "updated_at"}, "booking_updates": {"booking_id", "updated_at"}}
# Source float amounts become numeric(12,2): operational databases store money as exact decimals.
# datetime2 has no offset: values are UTC by convention (documented in the contract).
SQL_TYPES = {"bigint": "bigint", "string": "nvarchar(max)", "timestamp": "datetime2(6)", "boolean": "bit",
             "date": "date", "int": "int", "float": "numeric(12,2)"}
ADDED_COLUMNS = {"currency": "char(3)", "cancellation_reason": "nvarchar(max)"}  # batch 004, synthetic
CURRENCY = "EUR"
# The apostrophe in the first reason exercises SQL quote escaping.
CANCELLATION_REASONS = ["Guest's travel plans changed", "Duplicate booking", "Property unavailable"]
INSERT_CHUNK = 500

CONTRACT = {
    "source_system": f"Azure SQL Database (T-SQL) operational database, schema {SCHEMA}",
    "file_format": "sql: T-SQL scripts, UTF-8, one batch and one transaction (BEGIN TRANSACTION ... COMMIT TRANSACTION) per script, no GO",
    "delivery": "cdc",
    "grain": {
        "users": "one row per user (snapshot-style entity: inserts and occasional in-place updates)",
        "bookings": "one row per booking (current state: upserts and hard deletes)",
        "booking_updates": "one row per booking change event (append-only, never updated)",
    },
    "keys": {"users": ["user_id"], "bookings": ["booking_id"], "booking_updates": ["booking_update_id"]},
    "ordering": (
        "Apply scripts in file order: batch_NNN, then part. The guard table refuses re-applies and gaps. "
        "updated_at is not commit-ordered: rows share identical updated_at (batch 003) and a late update "
        "carries an updated_at older than the current maximum (batch 005)."
    ),
    "timestamp_semantics": (
        "datetime2(6) without offset, always UTC. created_at from the source. updated_at = last modification time written by the "
        "application as an explicit literal (not now()). Batch 001 keeps source updated_at; rows written in "
        "batch 002+ get their write time inside that batch's delivery window."
    ),
    "delete_semantics": (
        "users: never deleted. bookings: hard DELETE in batch 005, no tombstone; invisible to updated_at "
        "watermark extraction, visible to Change Tracking / CDC. booking_updates: FK ON DELETE CASCADE, so a "
        "booking's events are hard-deleted in the same transaction as the booking."
    ),
}
NOTES = [
    "users.updated_at is synthetic (the source users table has none): created_at for historical rows, write time afterwards.",
    "users.name and users.email are synthetic (common.synthetic_person('user', user_id)).",
    "bookings.total_amount / booking_updates.total_amount: source float rounded to numeric(12,2).",
    "Rows of window-2 entities (batch 002) get updated_at = synthetic write time in the batch-002 window; "
    "their source updated_at is replaced (created_at kept) so a watermark taken after 001 sees them.",
    "booking_updates rows with booking_update_id above the sampled maximum are synthetic events written by "
    "batches 003-005: a full copy of the booking after each UPDATE, same updated_at as the booking change.",
    f"bookings.currency and bookings.cancellation_reason are synthetic columns added in batch 004; currency is always {CURRENCY!r}.",
    "property_id has no FK: properties live in the external API source.",
    f"{SCHEMA}.applied_batches is a control table for the script guard; exclude it from extraction. "
    "It is not part of the expected state and not counted in file rows.",
    "File rows = rows inserted + updated + deleted by the script in the three data tables, cascaded deletes included.",
    "Expected state = exact content of the three source tables after the batch (a JDBC/CDC mirror). "
    "Defects describe how Silver should treat the rows; they are not removed from the source state.",
]


def _lit(v) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "1" if v else "0"
    if isinstance(v, (int, Decimal)):
        return str(v)
    if isinstance(v, datetime):  # naive UTC; the ISO 'T' form is independent of the session's DATEFORMAT
        return f"'{v.isoformat()}'"
    if isinstance(v, date):
        return f"'{v.isoformat()}'"
    if isinstance(v, str):
        return "N'" + v.replace("'", "''") + "'"
    raise TypeError(f"no SQL literal for {type(v).__name__}: {v!r}")


def _money(v):
    return None if v is None else Decimal(repr(v)).quantize(Decimal("0.01"))


def _sql_type(table: str, col: str) -> str:
    if col in ADDED_COLUMNS:
        return ADDED_COLUMNS[col]
    if table == "users" and col == "updated_at":
        return "datetime2(6)"
    return SQL_TYPES[SOURCE_TABLES[table][col]]


class _Script:
    """SQL body and row counts of one script, applied to the in-memory state as it is built."""

    def __init__(self, state: dict):
        self.state = state
        self.sql: list[str] = []
        self.counts = {t: {"inserts": 0, "updates": 0, "deletes": 0} for t in TABLES}

    @property
    def rows(self) -> int:
        return sum(sum(c.values()) for c in self.counts.values())

    def insert(self, table: str, rows: list[dict]) -> None:
        for i in range(0, len(rows), INSERT_CHUNK):
            chunk = rows[i:i + INSERT_CHUNK]
            cols = list(chunk[0])
            values = ",\n".join("(" + ", ".join(_lit(r[c]) for c in cols) + ")" for r in chunk)
            self.sql.append(f"INSERT INTO {SCHEMA}.{table} ({', '.join(cols)}) VALUES\n{values};")
        for r in rows:
            key = r[PK[table]]
            if key in self.state[table]:
                raise ValueError(f"{table} {key} inserted twice")
            self.state[table][key] = dict(r)
        self.counts[table]["inserts"] += len(rows)

    def update(self, table: str, key: int, changes: dict) -> dict:
        sets = ", ".join(f"{c} = {_lit(v)}" for c, v in changes.items())
        self.sql.append(f"UPDATE {SCHEMA}.{table} SET {sets} WHERE {PK[table]} = {key};")
        self.state[table][key].update(changes)
        self.counts[table]["updates"] += 1
        return self.state[table][key]

    def delete_bookings(self, keys: list[int]) -> list[int]:
        """Hard delete; returns the booking_update_ids removed by ON DELETE CASCADE."""
        self.sql.append(f"DELETE FROM {SCHEMA}.bookings WHERE booking_id IN ({', '.join(map(str, keys))});")
        cascaded = sorted(k for k, r in self.state["booking_updates"].items() if r["booking_id"] in set(keys))
        for k in keys:
            del self.state["bookings"][k]
        for k in cascaded:
            del self.state["booking_updates"][k]
        self.counts["bookings"]["deletes"] += len(keys)
        self.counts["booking_updates"]["deletes"] += len(cascaded)
        return cascaded


def _guard(script_id: str, prev: str | None) -> str:
    if prev is None:
        return (f"IF SCHEMA_ID(N'{SCHEMA}') IS NOT NULL\n"
                f"  THROW 50001, N'script {script_id}: schema {SCHEMA} already exists, refusing to apply it twice "
                f"(reset: see AZURE_SQL.md)', 1;")
    return f"""IF OBJECT_ID(N'{SCHEMA}.applied_batches', N'U') IS NULL
  THROW 50001, N'script {script_id}: {SCHEMA}.applied_batches does not exist, apply 001_01 first', 1;
IF EXISTS (SELECT 1 FROM {SCHEMA}.applied_batches WHERE script_id = N'{script_id}')
  THROW 50002, N'script {script_id} was already applied, refusing to apply it twice', 1;
DECLARE @last nvarchar(20) = (SELECT max(script_id) FROM {SCHEMA}.applied_batches);
IF @last IS NULL OR @last <> N'{prev}'
BEGIN
  DECLARE @msg nvarchar(200) = CONCAT(N'script {script_id} needs script {prev} applied first (last applied: ', COALESCE(@last, N'none'), N')');
  THROW 50003, @msg, 1;
END;"""


def _render(script_id: str, prev: str | None, title: str, body: list[str], pre_guard: list[str] = ()) -> bytes:
    batch = f"batch_{script_id[:3]}"
    record = f"INSERT INTO {SCHEMA}.applied_batches (script_id, batch) VALUES (N'{script_id}', N'{batch}');"
    parts = [
        f"-- wanderbricks Azure SQL source, script {script_id} ({batch}): {title}\n"
        "-- Generated by source_init/wb_gen/azure_sql.py. Apply in order, one script at a time (see AZURE_SQL.md).",
        "SET XACT_ABORT ON;",
        "BEGIN TRANSACTION;",
        _guard(script_id, prev),
        *pre_guard,
        record,
        *body,
        "COMMIT TRANSACTION;",
    ]
    return ("\n\n".join(parts) + "\n").encode("utf-8")


def _schema_sql() -> list[str]:
    def table(name: str, constraints: list[str]) -> str:
        cols = [f"  {c} {_sql_type(name, c)}{' NOT NULL' if c in NOT_NULL[name] else ''}" for c in COLUMNS[name]]
        return f"CREATE TABLE {SCHEMA}.{name} (\n" + ",\n".join(cols + [f"  {c}" for c in constraints]) + "\n);"

    return [
        f"EXEC(N'CREATE SCHEMA {SCHEMA}');  -- CREATE SCHEMA must be alone in its batch, hence EXEC",
        f"CREATE TABLE {SCHEMA}.applied_batches (\n  script_id nvarchar(20) NOT NULL PRIMARY KEY,\n  batch nvarchar(20) NOT NULL,\n"
        "  applied_at datetime2(6) NOT NULL DEFAULT SYSUTCDATETIME()\n);",
        table("users", ["PRIMARY KEY (user_id)"]),
        "-- property_id has no FK: properties live in the external API source.",
        table("bookings", ["PRIMARY KEY (booking_id)", f"FOREIGN KEY (user_id) REFERENCES {SCHEMA}.users (user_id)"]),
        "-- ON DELETE CASCADE: a hard-deleted booking takes its change events with it in the same transaction.",
        table("booking_updates", [
            "PRIMARY KEY (booking_update_id)",
            f"FOREIGN KEY (booking_id) REFERENCES {SCHEMA}.bookings (booking_id) ON DELETE CASCADE",
        ]),
        "-- (updated_at, pk) supports both plain and tie-breaker watermark queries.",
        f"CREATE INDEX users_updated_at_idx ON {SCHEMA}.users (updated_at, user_id);",
        f"CREATE INDEX bookings_updated_at_idx ON {SCHEMA}.bookings (updated_at, booking_id);",
        f"CREATE INDEX bookings_user_id_idx ON {SCHEMA}.bookings (user_id);",
        f"CREATE INDEX booking_updates_updated_at_idx ON {SCHEMA}.booking_updates (updated_at, booking_update_id);",
        f"CREATE INDEX booking_updates_booking_id_idx ON {SCHEMA}.booking_updates (booking_id);",
    ]


def _schema(state_cols: dict) -> dict:
    return {t: {c: _sql_type(t, c) for c in state_cols[t]} for t in TABLES}


def _ticks(universe: dict, batch: int, n: int) -> list:
    """n ascending write times inside batch N's window (one hour margin at both ends)."""
    start = delivery_time(universe, batch - 1) + timedelta(hours=1)
    step = timedelta(seconds=int((delivery_time(universe, batch) - timedelta(hours=1) - start).total_seconds()) // max(n, 1))
    return [start + i * step for i in range(n)]


def _user_row(u: dict, updated_at) -> dict:
    person = synthetic_person("user", u["user_id"])
    return {**{c: u[c] for c in SOURCE_TABLES["users"]}, "email": person["email"], "name": person["name"],
            "updated_at": updated_at}


def _source_row(table: str, r: dict) -> dict:
    row = {c: r[c] for c in COLUMNS[table]}
    row["total_amount"] = _money(row["total_amount"])
    row["updated_at"] = row["updated_at"] or row["created_at"]
    if row["updated_at"] is None:
        raise ValueError(f"{table} {r[PK[table]]} has neither updated_at nor created_at")
    return row


def _event(booking: dict, event_id: int) -> dict:
    """Synthetic booking_updates row: full copy of the booking after a change."""
    return {"booking_update_id": event_id,
            **{c: booking[c] for c in COLUMNS["booking_updates"] if c != "booking_update_id"}}


def _changes(*scripts: _Script) -> dict:
    by_table = {t: {k: sum(s.counts[t][k] for s in scripts) for k in ("inserts", "updates", "deletes")} for t in TABLES}
    totals = {k: sum(by_table[t][k] for t in TABLES) for k in ("inserts", "updates", "deletes")}
    return {**totals, "by_table": by_table}


def _set_state(batch, state: dict, note: str = "") -> None:
    records = [{"table": t, "pk": k, "row": r} for t in TABLES for k, r in state[t].items()]
    batch.set_expected_state(records, ["table", "pk"], note)


def _keys(table: str, ids) -> list[dict]:
    return [{"table": table, "pk": k} for k in ids]


def generate_azure_sql(universe: dict, cfg: GenConfig) -> FeedOutput:
    windows = assign_windows(universe)
    fb = FeedBuilder(FEED, CODE, cfg, CONTRACT, list(NOTES))
    state = {t: {} for t in TABLES}
    cols = {t: list(COLUMNS[t]) for t in TABLES}

    statuses = sorted({r["status"] for t in ("bookings", "booking_updates") for r in universe[t] if r["status"]})
    countries = sorted({u["country"] for u in universe["users"] if u["country"]})
    if len(statuses) < 2 or len(countries) < 2:
        raise ValueError(f"need at least two distinct booking statuses and user countries, got {statuses} / {countries}")
    cancel_status = next((s for s in statuses if "cancel" in s.lower()), None)
    if cancel_status is None:
        fb.notes.append("No status containing 'cancel' in the source domain: batch 004 cancellations keep their status "
                        "and only set cancellation_reason.")
    open_statuses = [s for s in statuses if s != cancel_status]
    amounts = sorted(_money(b["total_amount"]) for b in universe["bookings"] if b["total_amount"] is not None)
    property_ids = sorted({b["property_id"] for b in universe["bookings"]})
    next_id = {t: max([r[PK[t]] for r in universe[t]], default=0) + 1 for t in TABLES}

    def new_id(table: str) -> int:
        next_id[table] += 1
        return next_id[table] - 1

    def emit_event(s: _Script, booking: dict) -> dict:
        event = _event(booking, new_id("booking_updates"))
        s.insert("booking_updates", [event])
        return event

    # Batch 001: schema and historical load (window 1), source timestamps kept.
    b1 = fb.batch(1, "Schema, guard table and historical load of window-1 users, bookings and booking_updates")
    b1.add_file("azure_sql_001_01_schema.sql", _render("001_01", None, "schema, constraints and indexes", [], _schema_sql()),
                rows=0, note="DDL only")
    s = _Script(state)
    users1 = sorted((u for u in universe["users"] if windows.user[u["user_id"]] == 1), key=lambda u: u["user_id"])
    bookings1 = sorted((b for b in universe["bookings"] if windows.booking[b["booking_id"]] == 1), key=lambda b: b["booking_id"])
    events1 = sorted((e for e in universe["booking_updates"] if windows.booking[e["booking_id"]] == 1),
                     key=lambda e: e["booking_update_id"])
    s.insert("users", [_user_row(u, u["created_at"] or delivery_time(universe, 0)) for u in users1])
    s.insert("bookings", [_source_row("bookings", b) for b in bookings1])
    s.insert("booking_updates", [_source_row("booking_updates", e) for e in events1])
    b1.add_file("azure_sql_001_02_load.sql", _render("001_02", "001_01", "historical load (window 1)", s.sql), rows=s.rows)
    b1.expected_changes = _changes(s)
    b1.schema = _schema(cols)
    _set_state(b1, state)

    # Batch 002: window-2 entities, written in the batch-002 window so a watermark after 001 sees them.
    b2 = fb.batch(2, "New users, bookings and their booking_updates (window 2)")
    s = _Script(state)
    users2 = sorted((u for u in universe["users"] if windows.user[u["user_id"]] == 2), key=lambda u: u["user_id"])
    bookings2 = sorted((b for b in universe["bookings"] if windows.booking[b["booking_id"]] == 2),
                       key=lambda b: (b["created_at"], b["booking_id"]))
    events2 = sorted((e for e in universe["booking_updates"] if windows.booking[e["booking_id"]] == 2),
                     key=lambda e: (e["updated_at"] or e["created_at"], e["booking_update_id"]))
    ticks = iter(_ticks(universe, 2, len(users2) + len(bookings2) + len(events2)))
    if users2:
        s.insert("users", [_user_row(u, next(ticks)) for u in users2])
    if bookings2:
        s.insert("bookings", [{**_source_row("bookings", b), "updated_at": next(ticks)} for b in bookings2])
    if events2:
        s.insert("booking_updates", [{**_source_row("booking_updates", e), "updated_at": next(ticks)} for e in events2])
    b2.add_file("azure_sql_002_01_changes.sql", _render("002_01", "001_02", "new users, bookings, booking_updates", s.sql),
                rows=s.rows)
    b2.expected_changes = _changes(s)
    b2.schema = _schema(cols)
    _set_state(b2, state)

    # Batch 003: user updates, a bulk status change sharing one updated_at, business-key duplicate users.
    b3 = fb.batch(3, "User updates, bulk booking status change with identical updated_at, duplicate users by email")
    s = _Script(state)
    rng = cfg.rng(FEED, "batch_003")
    user_ids = sorted(state["users"])
    booking_ids = sorted(state["bookings"])
    moved = sorted(rng.sample(user_ids, max(2, len(user_ids) // 20)))
    originals = sorted(rng.sample([u for u in user_ids if u not in moved], 2))
    group = sorted(rng.sample(booking_ids, max(5, len(booking_ids) // 20)))
    ticks = _ticks(universe, 3, len(moved) + len(originals) + 1)
    shared_ts = ticks.pop(len(ticks) // 2)
    for uid, ts in zip(moved, ticks):
        new_country = rng.choice([c for c in countries if c != state["users"][uid]["country"]])
        s.update("users", uid, {"country": new_country, "updated_at": ts})
    group_events = []
    for bid in group:
        new_status = rng.choice([st for st in statuses if st != state["bookings"][bid]["status"]])
        group_events.append(emit_event(s, s.update("bookings", bid, {"status": new_status, "updated_at": shared_ts})))
    dups = []
    for orig, ts, email_fn in zip(originals, ticks[len(moved):], (str, str.upper)):
        dup = {**state["users"][orig], "user_id": new_id("users"), "created_at": ts, "updated_at": ts}
        dup["email"] = email_fn(dup["email"])
        s.insert("users", [dup])
        dups.append(dup["user_id"])
    f3 = b3.add_file("azure_sql_003_01_changes.sql", _render("003_01", "002_01", "updates, shared timestamps, duplicate users", s.sql),
                     rows=s.rows)
    b3.add_defect(
        "identical_timestamp",
        f"{len(group)} bookings and their {len(group)} booking_updates events share updated_at {shared_ts.isoformat(sep=' ')} "
        "(one bulk status change). An extraction paged by updated_at alone (WHERE updated_at > :wm, LIMIT n) loses the rows "
        "that share the boundary value.",
        _keys("bookings", group) + _keys("booking_updates", [e["booking_update_id"] for e in group_events]),
        "Extract with a composite watermark (updated_at, booking_id) > (:wm_ts, :wm_id) ordered by both columns.",
        file=f3,
    )
    for orig, dup, kind in zip(originals, dups, ("identical email", "same email in upper case")):
        b3.add_defect(
            "duplicate_key",
            f"users {dup} duplicates the business key (email) of user {orig}: {kind}. The PK on user_id cannot prevent it.",
            _keys("users", [orig, dup]),
            "Keep both rows in Bronze; in Silver detect duplicates on lower(email) and keep the oldest user_id as survivor.",
            file=f3,
        )
    b3.expected_changes = {**_changes(s), "duplicate_rows": len(dups),
                           "shared_updated_at_rows": {"bookings": len(group), "booking_updates": len(group_events)}}
    b3.schema = _schema(cols)
    _set_state(b3, state)

    # Batch 004: ADD COLUMN migration, then cancellations and new bookings, some with values only a CHECK could stop.
    b4 = fb.batch(4, "Schema evolution (currency, cancellation_reason) and bookings with quality problems")
    alter = f"ALTER TABLE {SCHEMA}.bookings ADD\n" + ",\n".join(f"  {c} {t} NULL" for c, t in ADDED_COLUMNS.items()) + ";"
    f41 = b4.add_file("azure_sql_004_01_schema_evolution.sql",
                      _render("004_01", "003_01", "ALTER TABLE bookings ADD currency, cancellation_reason", [alter]), rows=0, note="DDL only")
    for r in state["bookings"].values():
        r.update({c: None for c in ADDED_COLUMNS})
    cols["bookings"] += list(ADDED_COLUMNS)
    s = _Script(state)
    rng = cfg.rng(FEED, "batch_004")
    touched = set(group)
    cancellable = [b for b in sorted(state["bookings"]) if b not in touched and state["bookings"][b]["status"] != cancel_status]
    cancelled = sorted(rng.sample(cancellable, max(3, len(state["bookings"]) // 50)))
    bad_kinds = [("check_out_before_check_in", 2), ("zero_guests", 2), ("negative_total_amount", 2)]
    n_new = 4 + sum(n for _, n in bad_kinds)
    ticks = iter(_ticks(universe, 4, len(cancelled) + n_new))
    for i, bid in enumerate(cancelled):
        changes = {"status": cancel_status or state["bookings"][bid]["status"],
                   "cancellation_reason": CANCELLATION_REASONS[i % len(CANCELLATION_REASONS)],
                   "currency": CURRENCY, "updated_at": next(ticks)}
        emit_event(s, s.update("bookings", bid, changes))
    customers = [u for u in sorted(state["users"]) if u not in dups]
    new_bookings, bad = [], {}
    for kind in ["valid"] * 4 + [k for k, n in bad_kinds for _ in range(n)]:
        ts = next(ticks)
        check_in = ts.date() + timedelta(days=rng.randint(7, 90))
        nights = rng.randint(1, 7)
        row = {"booking_id": new_id("bookings"), "user_id": rng.choice(customers), "property_id": rng.choice(property_ids),
               "check_in": check_in, "check_out": check_in + timedelta(days=nights), "guests_count": rng.randint(1, 4),
               "total_amount": rng.choice(amounts), "status": rng.choice(open_statuses), "created_at": ts, "updated_at": ts,
               "currency": CURRENCY, "cancellation_reason": None}
        if kind == "check_out_before_check_in":
            row["check_out"] = check_in - timedelta(days=nights)
        elif kind == "zero_guests":
            row["guests_count"] = 0
        elif kind == "negative_total_amount":
            row["total_amount"] = -row["total_amount"]
        new_bookings.append(row)
        if kind != "valid":
            bad.setdefault(kind, []).append(row["booking_id"])
    s.insert("bookings", new_bookings)
    f42 = b4.add_file("azure_sql_004_02_changes.sql",
                      _render("004_02", "004_01", "cancellations and new bookings with currency", s.sql), rows=s.rows)
    b4.add_defect(
        "added_column",
        "bookings gains currency char(3) and cancellation_reason text. No default: rows not written since the ALTER "
        "keep NULL and their updated_at does not change.",
        [], "Evolve the target schema (new nullable columns); NULL currency means unknown, not EUR.", file=f41,
    )
    for kind, ids in bad.items():
        b4.add_defect(
            "invalid_value", f"new bookings with {kind.replace('_', ' ')}; no CHECK constraint stops them",
            _keys("bookings", ids), "Quarantine in Silver with the reason; batch 005 corrects them in the source.", file=f42,
        )
    b4.expected_changes = {**_changes(s), "invalid_rows": sum(len(v) for v in bad.values())}
    b4.schema = _schema(cols)
    b4.schema_changes = [f"bookings: added column {c} {t} (NULL for rows not written since 004)" for c, t in ADDED_COLUMNS.items()]
    _set_state(b4, state)

    # Batch 005: late update, hard deletes, recovery of 004's bad rows.
    b5 = fb.batch(5, "Late update, hard deletes of bookings (events cascade) and fixes for batch 004's invalid rows")
    s = _Script(state)
    rng = cfg.rng(FEED, "batch_005")
    bad_ids = sorted(i for ids in bad.values() for i in ids)
    untouched = [b for b in sorted(state["bookings"]) if b not in touched | set(cancelled) | set(bad_ids)]
    late = sorted(rng.sample(untouched, 2))
    deleted = sorted(rng.sample([b for b in untouched if b not in late], 3))
    late_ts = delivery_time(universe, 3) + timedelta(minutes=30)
    max_ts = max(r["updated_at"] for r in state["bookings"].values())
    if late_ts >= max_ts:
        raise ValueError(f"late update {late_ts} must be older than the current max updated_at {max_ts}")
    late_events = [
        emit_event(s, s.update("bookings", bid, {"guests_count": (state["bookings"][bid]["guests_count"] or 0) + 1,
                                                 "updated_at": late_ts}))
        for bid in late
    ]
    cascaded = s.delete_bookings(deleted)
    for bid, ts in zip(bad_ids, _ticks(universe, 5, len(bad_ids))):
        r = state["bookings"][bid]
        if r["check_out"] < r["check_in"]:
            fix = {"check_in": r["check_out"], "check_out": r["check_in"]}
        elif r["guests_count"] == 0:
            fix = {"guests_count": 1}
        else:
            fix = {"total_amount": -r["total_amount"]}
        emit_event(s, s.update("bookings", bid, {**fix, "updated_at": ts}))
    f5 = b5.add_file("azure_sql_005_01_changes.sql", _render("005_01", "004_02", "late update, hard deletes, recovery", s.sql),
                     rows=s.rows)
    b5.add_defect(
        "late_record",
        f"bookings updated with updated_at {late_ts.isoformat(sep=' ')}, older than the max updated_at "
        f"{max_ts.isoformat(sep=' ')} already extracted after 004; their events carry the same old updated_at.",
        _keys("bookings", late) + _keys("booking_updates", [e["booking_update_id"] for e in late_events]),
        "A watermark on updated_at misses these rows. Detect with a lookback window or reconciliation; CDC captures them.",
        file=f5,
    )
    b5.add_defect(
        "hard_delete",
        f"bookings hard-deleted; ON DELETE CASCADE also removed their {len(cascaded)} booking_updates rows. No tombstone.",
        _keys("bookings", deleted) + _keys("booking_updates", cascaded),
        "Invisible to watermark extraction: detect by comparing source keys (anti-join) or consume Change Tracking / CDC "
        "deletes; remove or flag the rows downstream.",
        file=f5,
    )
    b5.expected_changes = {**_changes(s), "late_rows": {"bookings": len(late), "booking_updates": len(late_events)},
                           "cascaded_deletes": {"booking_updates": len(cascaded)}, "recovered_rows": len(bad_ids)}
    b5.schema = _schema(cols)
    _set_state(b5, state, "batch 004 invalid bookings corrected in place")
    return fb.build()
