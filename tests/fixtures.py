"""Fake universe with the same tables, columns and Python types that Spark's
`Row.asDict(recursive=True)` returns for samples.wanderbricks.

Value domains (statuses, methods, events) are guesses; generators must read
domains from the universe instead of hardcoding them.
"""

import random
from datetime import date, datetime, timedelta
from decimal import Decimal

BOOKING_STATUSES = ["confirmed", "pending", "cancelled"]
PAYMENT_METHODS = ["credit_card", "paypal", "bank_transfer"]
PAYMENT_STATUSES = ["completed", "pending", "failed"]
EVENTS = ["view", "click", "search", "filter"]
DEVICES = ["mobile", "desktop", "tablet"]
REFERRERS = ["google", "direct", "email", "social"]


def make_universe(n_bookings: int = 80, seed: int = 7) -> dict:
    rng = random.Random(seed)
    t0 = datetime(2025, 1, 1)

    def ts(days_max=365):
        return t0 + timedelta(seconds=rng.randint(0, days_max * 86400))

    countries = [
        {"country": "Spain", "country_code": "ES", "continent": "Europe"},
        {"country": "France", "country_code": "FR", "continent": "Europe"},
        {"country": "Japan", "country_code": "JP", "continent": "Asia"},
    ]
    destinations = [
        {
            "destination_id": i,
            "destination": f"City {i}",
            "country": countries[i % 3]["country"],
            "state_or_province": f"Province {i}",
            "state_or_province_code": f"P{i}",
            "description": f"A lovely place, with sights {i}",
        }
        for i in range(1, 11)
    ]
    hosts = [
        {
            "host_id": 100 + i,
            "name": f"Host {i}",
            "email": f"host{i}@x.test",
            "phone": "000",
            "is_verified": i % 2 == 0,
            "is_active": True,
            "rating": round(rng.uniform(3, 5), 1),
            "country": countries[i % 3]["country"],
            "joined_at": date(2020, 1, 1) + timedelta(days=i * 30),
        }
        for i in range(1, 9)
    ]
    employees = [
        {
            "employee_id": 500 + i,
            "host_id": hosts[i % len(hosts)]["host_id"],
            "name": f"Emp {i}",
            "role": rng.choice(["manager", "cleaner"]),
            "email": f"e{i}@x.test",
            "phone": "000",
            "country": "Spain",
            "joined_at": date(2021, 1, 1),
            "end_service_date": None if i % 3 else date(2024, 6, 1),
            "is_currently_employed": bool(i % 3),
        }
        for i in range(1, 13)
    ]
    properties = [
        {
            "property_id": 1000 + i,
            "host_id": hosts[i % len(hosts)]["host_id"],
            "destination_id": destinations[i % len(destinations)]["destination_id"],
            "title": f"Flat {i}",
            "description": f"Nice flat {i}, near the beach",
            "base_price": float(rng.randint(50, 400)),
            "property_type": rng.choice(["apartment", "house", "villa"]),
            "max_guests": rng.randint(1, 8),
            "bedrooms": rng.randint(1, 4),
            "bathrooms": rng.randint(1, 3),
            "property_latitude": rng.uniform(-60, 60),
            "property_longitude": rng.uniform(-170, 170),
            "created_at": date(2022, 1, 1) + timedelta(days=i),
        }
        for i in range(1, 21)
    ]
    amenities = [
        {"amenity_id": i, "name": n, "category": c, "icon": n.lower()}
        for i, (n, c) in enumerate([("Wifi", "basic"), ("Pool", "outdoor"), ("TV", "entertainment"), ("Kitchen", "basic")], 1)
    ]
    property_amenities = [
        {"property_id": p["property_id"], "amenity_id": a["amenity_id"]}
        for p in properties
        for a in amenities
        if rng.random() < 0.5
    ]
    property_images = [
        {
            "image_id": 9000 + n,
            "property_id": p["property_id"],
            "url": f"https://img.example.com/{p['property_id']}/{s}.jpg",
            "sequence": s,
            "is_primary": s == 1,
            "uploaded_at": date(2023, 1, 1),
        }
        for n, (p, s) in enumerate(((p, s) for p in properties for s in range(1, 3)))
    ]
    users = [
        {
            "user_id": 10_000 + i,
            "email": f"u{i}@x.test",
            "name": f"User {i}",
            "country": countries[i % 3]["country"],
            "user_type": rng.choice(["guest", "business"]),
            "created_at": t0 - timedelta(days=rng.randint(1, 400)),
            "is_business": i % 5 == 0,
            "company_name": f"Co {i}" if i % 5 == 0 else None,
        }
        for i in range(1, 41)
    ]
    bookings, payments, booking_updates, reviews = [], [], [], []
    for i in range(1, n_bookings + 1):
        u, p = rng.choice(users), rng.choice(properties)
        created = ts()
        check_in = (created + timedelta(days=rng.randint(5, 60))).date()
        b = {
            "booking_id": 50_000 + i,
            "user_id": u["user_id"],
            "property_id": p["property_id"],
            "check_in": check_in,
            "check_out": check_in + timedelta(days=rng.randint(1, 10)),
            "guests_count": rng.randint(1, 4),
            "total_amount": round(rng.uniform(80, 2000), 2),
            "status": rng.choice(BOOKING_STATUSES),
            "created_at": created,
            "updated_at": created + timedelta(hours=rng.randint(0, 48)),
        }
        bookings.append(b)
        for k in range(rng.randint(0, 2)):
            booking_updates.append(
                {**b, "booking_update_id": 70_000 + len(booking_updates), "status": rng.choice(BOOKING_STATUSES),
                 "updated_at": b["updated_at"] + timedelta(hours=k + 1)}
            )
        payments.append(
            {
                "payment_id": 80_000 + i,
                "booking_id": b["booking_id"],
                "amount": Decimal(str(b["total_amount"])).quantize(Decimal("0.0001")),
                "payment_method": rng.choice(PAYMENT_METHODS),
                "status": rng.choice(PAYMENT_STATUSES),
                "payment_date": created + timedelta(minutes=rng.randint(1, 600)),
            }
        )
        if rng.random() < 0.6:
            rc = created + timedelta(days=rng.randint(10, 90))
            reviews.append(
                {
                    "review_id": 90_000 + i,
                    "booking_id": b["booking_id"],
                    "property_id": b["property_id"],
                    "user_id": b["user_id"],
                    "rating": float(rng.randint(1, 5)),
                    "comment": rng.choice(["Great stay", "Too noisy, but clean", 'Host said "welcome"', None]),
                    "created_at": rc,
                    "updated_at": rc,
                    "is_deleted": False,
                }
            )
    clickstream = [
        {
            "event": rng.choice(EVENTS),
            "metadata": {"device": rng.choice(DEVICES), "referrer": rng.choice(REFERRERS)},
            "property_id": rng.choice(properties)["property_id"] if rng.random() < 0.8 else None,
            "timestamp": ts(),
            "user_id": rng.choice(users)["user_id"],
        }
        for _ in range(300)
    ]
    page_views = [
        {
            "view_id": 200_000 + i,
            "user_id": rng.choice(users)["user_id"],
            "property_id": (pid := rng.choice(properties)["property_id"]),
            "page_url": f"https://wanderbricks.example.com/property/{pid}",
            "device_type": rng.choice(DEVICES),
            "referrer": rng.choice(REFERRERS),
            "timestamp": ts(),
        }
        for i in range(200)
    ]
    customer_support_logs = []
    for i in range(30):
        created = ts()
        customer_support_logs.append(
            {
                "ticket_id": f"T-{i:05d}",
                "user_id": rng.choice(users)["user_id"],
                "support_agent_id": f"agent_{rng.randint(1, 5)}",
                "created_at": created.strftime("%Y-%m-%dT%H:%M:%S"),
                "messages": [
                    {
                        "message": f"message {m}",
                        "sender": "user" if m % 2 == 0 else "agent",
                        "sentiment": rng.choice(["positive", "neutral", "negative"]),
                        "timestamp": (created + timedelta(minutes=10 * m)).strftime("%Y-%m-%dT%H:%M:%S"),
                    }
                    for m in range(rng.randint(1, 4))
                ],
            }
        )
    return {
        "users": users,
        "hosts": hosts,
        "employees": employees,
        "properties": properties,
        "amenities": amenities,
        "property_amenities": property_amenities,
        "property_images": property_images,
        "destinations": destinations,
        "countries": countries,
        "bookings": bookings,
        "booking_updates": booking_updates,
        "payments": payments,
        "reviews": reviews,
        "clickstream": clickstream,
        "page_views": page_views,
        "customer_support_logs": customer_support_logs,
    }
