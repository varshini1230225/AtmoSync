{{ config(materialized='view') }}

select
    event_id,
    container_id,
    event_timestamp,
    lower(commodity) as commodity,
    temperature,
    humidity,
    vibration,
    ingested_at
from ATMO_SYNC.RAW.CONTAINER_TELEMETRY
where container_id is not null
