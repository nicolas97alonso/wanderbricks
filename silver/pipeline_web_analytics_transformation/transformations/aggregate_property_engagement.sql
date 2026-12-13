create or replace materialized view wanderbricks_dev.gold.property_engagement 
as 
select  
    property_id,
    count(*) as total_page_views,
    count(distinct user_id) as unique_visitors,	
    avg(load_ms) as avg_load_ms, 
    avg(ttfb_ms) as avg_ttfb_ms, 
    max(load_ms) as max_load_ms	
from wanderbricks_dev.silver.page_views
where property_id is not null
group by property_id;