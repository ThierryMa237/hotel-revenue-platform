with bookings as (
    select *
    from {{ ref('stg_bookings') }}
    where not is_canceled                                       -- seules les résas honorées occupent une chambre
      and stays_in_weekend_nights + stays_in_week_nights > 0    -- on exclut les "day use" (0 nuit)
      and adr >= 0 and adr < 1000                               -- on exclut les valeurs aberrantes
)

select
    b.booking_id,
    b.hotel,
    b.adr,
    night::date as stay_date
from bookings as b
cross join lateral generate_series(
    b.arrival_date,
    b.arrival_date + (b.stays_in_weekend_nights + b.stays_in_week_nights - 1),
    interval '1 day'
) as night