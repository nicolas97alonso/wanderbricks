create or refresh streaming table wanderbricks_dev.silver.page_views
constraint valid_label expect (label not null)
constraint valid_user_id expect (customer_id not null) violation fail update
constraint valid_load_ms expect (load_ms > 0) violation drop row
as
select 
    device_type, 
    event_id,
    page_url, 
    property_id, 
    referrer,
    user_id,
    view_id,
    inline(page.breadcrumbs) as (label, level),
    perf.load_ms as load_ms, 
    perf.ttfb_ms as ttb_ms
from wanderbricks_dev.bronze.page_views