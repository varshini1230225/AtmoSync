{{ config(materialized='table') }}

select
    r.container_id,
    r.commodity,
    r.risk_level,
    r.demo_risk_score,
    route.destination,
    route.distance_km,
    route.eta_hours,
    price.price_per_kg,
    -- Demo opportunity flag: risk elevated and destination ETA under 24 hours.
    -- This is not a validated spoilage or financial arbitrage formula.
    case
        when r.risk_level in ('HIGH', 'MEDIUM')
         and route.eta_hours < 24
         and price.price_per_kg is not null
        then 'REVIEW_REROUTE'
        else 'MONITOR'
    end as action_flag
from {{ ref('container_risk') }} r
left join ATMO_SYNC.RAW.CONTAINER_ROUTE route
    on r.container_id = route.container_id
left join ATMO_SYNC.RAW.COMMODITY_PRICE price
    on r.commodity = lower(price.commodity)
   and route.destination = price.market
