create or refresh streaming table wanderbricks_dev.silver.page_views (
    constraint valid_level_1 expect (level_1 is not null),
    constraint valid_user_id expect (user_id is not null) on violation fail update,
    constraint valid_load_ms expect (load_ms > 0) on violation drop row
)
as
select
    device_type,
    event_id,
    page_url,
    property_id,
    referrer,
    user_id,
    view_id,
    get(page.breadcrumbs, 0).label as level_1,
    get(page.breadcrumbs, 1).label as level_2,
    get(page.breadcrumbs, 2).label as level_3,
    try_cast(perf.load_ms as bigint) as load_ms,
    try_cast(perf.ttfb_ms as bigint) as ttfb_ms
from stream(wanderbricks_dev.bronze.page_views);