"""Small deterministic helpers shared by the generators."""

import hashlib
import json
import random
import uuid
from datetime import date, datetime, timedelta
from decimal import Decimal

_NAMESPACE = uuid.UUID("6f1c8a52-1d0e-4c55-9d43-2b8f0c6e7a11")

FIRST_NAMES = [
    "Ana", "Ben", "Carla", "Dario", "Elena", "Femi", "Greta", "Hugo", "Ines", "Jonas",
    "Kai", "Lena", "Marta", "Nico", "Olga", "Pablo", "Quinn", "Rosa", "Sven", "Tara",
    "Umar", "Vera", "Wim", "Xenia", "Yusuf", "Zoe",
]
LAST_NAMES = [
    "Alder", "Brook", "Castell", "Dorn", "Eskel", "Faro", "Garnet", "Holm", "Ivers", "Jarl",
    "Kestrel", "Lund", "Moreau", "Nadal", "Orsk", "Pell", "Quist", "Rook", "Sallow", "Teague",
]


def stable_uuid(*parts) -> str:
    return str(uuid.uuid5(_NAMESPACE, "|".join(str(p) for p in parts)))


def synthetic_person(entity: str, entity_id) -> dict:
    """Deterministic fake name/email/phone for one entity. Same input, same person."""
    rng = random.Random(f"person|{entity}|{entity_id}")
    first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
    return {
        "name": f"{first} {last}",
        "email": f"{first.lower()}.{last.lower()}.{entity_id}@example.com",
        # 555-01xx is reserved for fiction
        "phone": f"+1-555-01{rng.randint(0, 99):02d}-{rng.randint(1000, 9999)}",
    }


def to_jsonable(obj):
    if isinstance(obj, dict):
        return {str(k): to_jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [to_jsonable(v) for v in obj]
    if isinstance(obj, datetime):
        return obj.isoformat(sep=" ")
    if isinstance(obj, date):
        return obj.isoformat()
    if isinstance(obj, Decimal):
        return str(obj)
    return obj


def canonical_json(obj) -> str:
    return json.dumps(to_jsonable(obj), sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def fmt_ts(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%d %H:%M:%S")


def day_start(ts: datetime) -> datetime:
    return ts.replace(hour=0, minute=0, second=0, microsecond=0)


def add_days(ts: datetime, days: float) -> datetime:
    return ts + timedelta(days=days)
