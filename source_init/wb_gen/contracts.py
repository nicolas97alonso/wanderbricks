"""Expected columns of samples.wanderbricks.

Taken from a public schema snapshot dated 2026-08-01. 00_discover_sources checks
the live tables against this and fails if a column is missing or its type differs.
"""

SOURCE_TABLES = {
    "users": {
        "user_id": "bigint",
        "email": "string",
        "name": "string",
        "country": "string",
        "user_type": "string",
        "created_at": "timestamp",
        "is_business": "boolean",
        "company_name": "string",
    },
    "hosts": {
        "host_id": "bigint",
        "name": "string",
        "email": "string",
        "phone": "string",
        "is_verified": "boolean",
        "is_active": "boolean",
        "rating": "float",
        "country": "string",
        "joined_at": "date",
    },
    "employees": {
        "employee_id": "bigint",
        "host_id": "bigint",
        "name": "string",
        "role": "string",
        "email": "string",
        "phone": "string",
        "country": "string",
        "joined_at": "date",
        "end_service_date": "date",
        "is_currently_employed": "boolean",
    },
    "properties": {
        "property_id": "bigint",
        "host_id": "bigint",
        "destination_id": "bigint",
        "title": "string",
        "description": "string",
        "base_price": "float",
        "property_type": "string",
        "max_guests": "int",
        "bedrooms": "int",
        "bathrooms": "int",
        "property_latitude": "float",
        "property_longitude": "float",
        "created_at": "date",
    },
    "amenities": {
        "amenity_id": "bigint",
        "name": "string",
        "category": "string",
        "icon": "string",
    },
    "property_amenities": {
        "property_id": "bigint",
        "amenity_id": "bigint",
    },
    "property_images": {
        "image_id": "bigint",
        "property_id": "bigint",
        "url": "string",
        "sequence": "int",
        "is_primary": "boolean",
        "uploaded_at": "date",
    },
    "destinations": {
        "destination_id": "bigint",
        "destination": "string",
        "country": "string",
        "state_or_province": "string",
        "state_or_province_code": "string",
        "description": "string",
    },
    "countries": {
        "country": "string",
        "country_code": "string",
        "continent": "string",
    },
    "bookings": {
        "booking_id": "bigint",
        "user_id": "bigint",
        "property_id": "bigint",
        "check_in": "date",
        "check_out": "date",
        "guests_count": "int",
        "total_amount": "float",
        "status": "string",
        "created_at": "timestamp",
        "updated_at": "timestamp",
    },
    "booking_updates": {
        "booking_update_id": "bigint",
        "booking_id": "bigint",
        "user_id": "bigint",
        "property_id": "bigint",
        "check_in": "date",
        "check_out": "date",
        "guests_count": "int",
        "total_amount": "float",
        "status": "string",
        "created_at": "timestamp",
        "updated_at": "timestamp",
    },
    "payments": {
        "payment_id": "bigint",
        "booking_id": "bigint",
        "amount": "decimal(15,4)",
        "payment_method": "string",
        "status": "string",
        "payment_date": "timestamp",
    },
    "reviews": {
        "review_id": "bigint",
        "booking_id": "bigint",
        "property_id": "bigint",
        "user_id": "bigint",
        "rating": "double",
        "comment": "string",
        "created_at": "timestamp",
        "updated_at": "timestamp",
        "is_deleted": "boolean",
    },
    "clickstream": {
        "event": "string",
        "metadata": "struct<device:string,referrer:string>",
        "property_id": "bigint",
        "timestamp": "timestamp",
        "user_id": "bigint",
    },
    "page_views": {
        "view_id": "bigint",
        "user_id": "bigint",
        "property_id": "bigint",
        "page_url": "string",
        "device_type": "string",
        "referrer": "string",
        "timestamp": "timestamp",
    },
    "customer_support_logs": {
        "ticket_id": "string",
        "user_id": "bigint",
        "support_agent_id": "string",
        "created_at": "string",
        "messages": "array<struct<message:string,sender:string,sentiment:string,timestamp:string>>",
    },
}

# Primary keys as far as the source is expected to honour them. Discovery measures it.
PRIMARY_KEYS = {
    "users": ["user_id"],
    "hosts": ["host_id"],
    "employees": ["employee_id"],
    "properties": ["property_id"],
    "amenities": ["amenity_id"],
    "property_amenities": ["property_id", "amenity_id"],
    "property_images": ["image_id"],
    "destinations": ["destination_id"],
    "countries": ["country"],
    "bookings": ["booking_id"],
    "booking_updates": ["booking_update_id"],
    "payments": ["payment_id"],
    "reviews": ["review_id"],
    "page_views": ["view_id"],  # assumed; NOT unique in the real source, discovery reports it
    "customer_support_logs": ["ticket_id"],
}

# (child table, child column, parent table, parent column)
FOREIGN_KEYS = [
    ("bookings", "user_id", "users", "user_id"),
    ("bookings", "property_id", "properties", "property_id"),
    ("booking_updates", "booking_id", "bookings", "booking_id"),
    ("payments", "booking_id", "bookings", "booking_id"),
    ("reviews", "booking_id", "bookings", "booking_id"),
    ("reviews", "property_id", "properties", "property_id"),
    ("reviews", "user_id", "users", "user_id"),
    ("properties", "host_id", "hosts", "host_id"),
    ("properties", "destination_id", "destinations", "destination_id"),
    ("employees", "host_id", "hosts", "host_id"),
    ("property_amenities", "property_id", "properties", "property_id"),
    ("property_amenities", "amenity_id", "amenities", "amenity_id"),
    ("property_images", "property_id", "properties", "property_id"),
    ("clickstream", "user_id", "users", "user_id"),
    ("clickstream", "property_id", "properties", "property_id"),
    ("page_views", "user_id", "users", "user_id"),
    ("page_views", "property_id", "properties", "property_id"),
    ("customer_support_logs", "user_id", "users", "user_id"),
]


def normalize_type(spark_type: str) -> str:
    return spark_type.lower().replace(" ", "")


def check_columns(table: str, actual: dict[str, str]) -> list[str]:
    """Return human-readable problems; empty list means the table matches the contract."""
    problems = []
    actual = {k.lower(): normalize_type(v) for k, v in actual.items()}
    for col, expected in SOURCE_TABLES[table].items():
        if col not in actual:
            problems.append(f"{table}.{col}: missing (expected {expected})")
        elif actual[col] != normalize_type(expected):
            problems.append(f"{table}.{col}: type {actual[col]} (expected {expected})")
    return problems
