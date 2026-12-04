with nights as (
    select * from {{ ref('int_booking_nights') }}
),

daily as (
    SELECT
        hotel,
        stay_date,
        count(*)    as rooms_sold,
        sum(adr)    room_revenue
    from nights
    group by hotel, stay_date
),

with_capacity as (
    SELECT
        *,
        max(rooms_sold) over (partition by hotel) as estimated_capacity
    from daily
)

select 
    hotel,
    stay_date,
    rooms_sold,
    estimated_capacity,
    round(room_revenue, 2)  as room_revenue,
    round(room_revenue / rooms_sold,2)    as adr,
    round(rooms_sold::numeric / estimated_capacity, 3)  as occupancy_rate,
    round(room_revenue / estimated_capacity, 2)     as revpar
from with_capacity
order by hotel, stay_date