"""Deterministic bounded sample of samples.wanderbricks. Needs Spark; runs in Databricks only.

Selection is `ORDER BY xxhash64(key, seed)` so the same seed + size always picks the
same rows. Every child row references a sampled parent, so referential integrity
holds before any intentional defect is injected.
"""

from .config import GenConfig
from .contracts import PRIMARY_KEYS, SOURCE_TABLES, check_columns

VIEW_PREFIX = "wb_s_"
# Measured in the real source: page_views.view_id repeats (2970 of 3000 sampled rows were duplicates).
NOT_UNIQUE = {"page_views"}


def verify_contract(spark, source_schema: str) -> None:
    problems = []
    for table in SOURCE_TABLES:
        try:
            fields = spark.table(f"{source_schema}.{table}").schema.fields
        except Exception as exc:  # noqa: BLE001 - surface any lookup failure as a contract problem
            problems.append(f"{table}: cannot read ({exc.__class__.__name__}: {exc})")
            continue
        problems += check_columns(table, {f.name: f.dataType.simpleString() for f in fields})
    if problems:
        raise RuntimeError("Source does not match wb_gen/contracts.py:\n  " + "\n  ".join(problems))


def _sample_sql(src: str, seed: int, limits: dict) -> dict[str, str]:
    v = VIEW_PREFIX
    valid_props = (
        f"SELECT p.property_id FROM {src}.properties p "
        f"JOIN {src}.hosts h ON p.host_id = h.host_id "
        f"JOIN {src}.destinations d ON p.destination_id = d.destination_id"
    )
    return {
        "bookings": f"""
            SELECT b.* FROM {src}.bookings b
            WHERE b.created_at IS NOT NULL  -- every feed's batch windows are derived from booking created_at
              AND b.user_id IN (SELECT user_id FROM {src}.users)
              AND b.property_id IN (
                SELECT p.property_id FROM {src}.properties p
                JOIN {src}.hosts h ON p.host_id = h.host_id
                JOIN {src}.destinations d ON p.destination_id = d.destination_id)
            ORDER BY xxhash64(b.booking_id, {seed}), b.booking_id
            LIMIT {limits['bookings']}""",
        # Events are chosen from the whole source, not from the booking users: few booking users have events.
        # Their users and properties are then added to the sample, so references still resolve.
        "clickstream": f"""
            SELECT c.* FROM {src}.clickstream c
            WHERE c.timestamp IS NOT NULL
              AND c.user_id IN (SELECT user_id FROM {src}.users)
              AND (c.property_id IS NULL OR c.property_id IN ({valid_props}))
            ORDER BY xxhash64(c.user_id, c.property_id, c.event, c.timestamp, {seed}), c.timestamp
            LIMIT {limits['events']}""",
        "page_views": f"""
            SELECT p.* FROM {src}.page_views p
            WHERE p.timestamp IS NOT NULL
              AND p.user_id IN (SELECT user_id FROM {src}.users)
              AND (p.property_id IS NULL OR p.property_id IN ({valid_props}))
            ORDER BY xxhash64(p.view_id, p.user_id, p.property_id, p.timestamp, {seed}), p.timestamp
            LIMIT {limits['events']}""",
        "customer_support_logs": f"""
            SELECT * FROM {src}.customer_support_logs
            WHERE user_id IN (SELECT user_id FROM {src}.users)
            ORDER BY xxhash64(ticket_id, {seed}), ticket_id
            LIMIT {limits['tickets']}""",
        "extra_users": f"""
            SELECT u.* FROM {src}.users u LEFT ANTI JOIN {v}bookings b ON u.user_id = b.user_id
            ORDER BY xxhash64(u.user_id, {seed}), u.user_id
            LIMIT {limits['extra_users']}""",
        "users": f"""
            SELECT * FROM {src}.users WHERE user_id IN (
              SELECT user_id FROM {v}bookings
              UNION SELECT user_id FROM {v}extra_users
              UNION SELECT user_id FROM {v}clickstream
              UNION SELECT user_id FROM {v}page_views
              UNION SELECT user_id FROM {v}customer_support_logs)""",
        "properties": f"""
            SELECT * FROM {src}.properties WHERE property_id IN (
              SELECT property_id FROM {v}bookings
              UNION SELECT property_id FROM {v}clickstream WHERE property_id IS NOT NULL
              UNION SELECT property_id FROM {v}page_views WHERE property_id IS NOT NULL)""",
        "hosts": f"SELECT * FROM {src}.hosts WHERE host_id IN (SELECT host_id FROM {v}properties)",
        "destinations": f"SELECT * FROM {src}.destinations",
        "countries": f"SELECT * FROM {src}.countries",
        "amenities": f"SELECT * FROM {src}.amenities",
        "employees": f"SELECT * FROM {src}.employees WHERE host_id IN (SELECT host_id FROM {v}hosts)",
        "property_amenities": f"""
            SELECT * FROM {src}.property_amenities
            WHERE property_id IN (SELECT property_id FROM {v}properties)
              AND amenity_id IN (SELECT amenity_id FROM {src}.amenities)""",
        "property_images": f"SELECT * FROM {src}.property_images WHERE property_id IN (SELECT property_id FROM {v}properties)",
        "payments": f"SELECT * FROM {src}.payments WHERE booking_id IN (SELECT booking_id FROM {v}bookings)",
        "booking_updates": f"""
            SELECT * FROM {src}.booking_updates WHERE booking_id IN (SELECT booking_id FROM {v}bookings)""",
        "reviews": f"""
            SELECT * FROM {src}.reviews
            WHERE booking_id IN (SELECT booking_id FROM {v}bookings)
              AND user_id IN (SELECT user_id FROM {v}users)
              AND property_id IN (SELECT property_id FROM {v}properties)""",
    }


def _dedupe(rows: list[dict], key: list[str]) -> tuple[list[dict], int]:
    """Keep one row per key (first in a stable order) so injected duplicates are the only duplicates."""
    seen, out = set(), []
    for r in sorted(rows, key=lambda r: repr(sorted(r.items()))):
        k = tuple(r[c] for c in key)
        if k not in seen:
            seen.add(k)
            out.append(r)
    return out, len(rows) - len(out)


def load_universe(spark, cfg: GenConfig, check_contract: bool = True) -> tuple[dict, dict]:
    """Return (universe, report). universe: table -> list of row dicts."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    if check_contract:
        verify_contract(spark, cfg.source_schema)
    universe, report = {}, {"source_duplicates_removed": {}, "rows": {}}
    for name, sql in _sample_sql(cfg.source_schema, cfg.seed, cfg.limits).items():
        df = spark.sql(sql)
        df.createOrReplaceTempView(f"{VIEW_PREFIX}{name}")
        if name == "extra_users":
            continue
        rows = [r.asDict(recursive=True) for r in df.collect()]
        if name in PRIMARY_KEYS and name not in NOT_UNIQUE:
            rows, removed = _dedupe(rows, PRIMARY_KEYS[name])
            report["source_duplicates_removed"][name] = removed
        universe[name] = rows
        report["rows"][name] = len(rows)
    return universe, report
