create or refresh streaming table wanderbricks_dev.bronze.page_views
as 
select 
    *, 
    _metadata.file_name file_name, 
    current_timestamp() as ingestion_timestamp
from stream read_files(
  '/Volumes/wanderbricks_dev/landing/source_files/inbox/run_001/page_views/',
  format => 'json',
  recursiveFileLookup => true
)


