{{ config(materialized='table') }}

with latest_reading as (
    select *
    from {{ ref('stg_container_telemetry') }}
    qualify row_number() over (
        partition by container_id
        order by event_timestamp desc
    ) = 1
)
select
    container_id,
    commodity,
    event_timestamp as last_seen_at,
    temperature,
    humidity,
    vibration,
    case
        when temperature >= 28 or humidity >= 85 then 'HIGH'
        when temperature >= 22 or humidity >= 75 then 'MEDIUM'
        else 'LOW'
    end as risk_level,
    -- Illustrative score only; calibrate by commodity and validate before operational use.
    greatest(0, least(100,
        (greatest(temperature - 18, 0) * 2)
        + (greatest(humidity - 70, 0) * 0.8)
        + (vibration * 3)
    )) as demo_risk_score
from latest_reading
