"""Shared timeline for all feeds, so cross-feed references stay consistent.

`universe` is a dict of table name -> list of row dicts, as returned by
`sampling.load_universe` (Databricks) or `tests/fixtures.make_universe` (local).

Windows: every booking is either historical (window 1, delivered in batch 001)
or new (window 2, delivered in batch 002). Parents take the earliest window of
their children, so a parent is always delivered no later than what references it.
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta

from .common import day_start

NEW_FRACTION = 0.2


@dataclass(frozen=True)
class Windows:
    booking: dict
    user: dict
    property: dict
    host: dict
    destination: dict


def assign_windows(universe: dict) -> Windows:
    bookings = sorted(universe["bookings"], key=lambda b: (b["created_at"], b["booking_id"]))
    cut = len(bookings) - int(len(bookings) * NEW_FRACTION)
    booking = {b["booking_id"]: (1 if i < cut else 2) for i, b in enumerate(bookings)}

    def earliest(rows, key, child_window, child_key):
        out = {}
        for r in rows:
            w = child_window.get(r[child_key], 1)
            out[r[key]] = min(out.get(r[key], 2), w)
        return out

    user = {u["user_id"]: 1 for u in universe["users"]}
    user.update(earliest(universe["bookings"], "user_id", booking, "booking_id"))
    prop = earliest(universe["bookings"], "property_id", booking, "booking_id")
    for p in universe["properties"]:
        prop.setdefault(p["property_id"], 1)
    host = {h["host_id"]: 1 for h in universe["hosts"]}
    host.update(earliest(universe["properties"], "host_id", prop, "property_id"))
    dest = {d["destination_id"]: 1 for d in universe["destinations"]}
    dest.update(earliest(universe["properties"], "destination_id", prop, "property_id"))
    return Windows(booking, user, prop, host, dest)


def _as_datetime(v):
    if isinstance(v, datetime):
        return v
    if isinstance(v, date):
        return datetime(v.year, v.month, v.day)
    return None


def simulation_anchor(universe: dict) -> datetime:
    """Midnight after the latest timestamp in the sample. Batch deliveries happen after it."""
    latest = None
    for table in ("bookings", "booking_updates", "payments", "reviews", "clickstream", "page_views", "users"):
        for row in universe.get(table, []):
            for v in row.values():
                ts = _as_datetime(v)
                if ts and (latest is None or ts > latest):
                    latest = ts
    if latest is None:
        raise ValueError("universe has no timestamps")
    return day_start(latest) + timedelta(days=1)


def delivery_time(universe: dict, batch: int) -> datetime:
    """Synthetic wall-clock time when batch N is delivered: anchor + (N-1) days at 06:00."""
    return simulation_anchor(universe) + timedelta(days=batch - 1, hours=6)
