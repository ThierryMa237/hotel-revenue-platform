with source as (
    select booking_id, payload, ingested_at
    from {{ source('raw', 'bookings') }}
)

select
    booking_id,
    payload->>'hotel'                       as hotel,
    (payload->>'is_canceled')::int = 1      as is_canceled,
    (payload->>'lead_time')::int            as lead_time,
    (payload->>'booking_date')::date        as booking_date,
    (payload->>'arrival_date')::date        as arrival_date,
    (payload->>'adr')::numeric(10, 2)       as adr,
    (payload->>'stays_in_weekend_nights')::int         as stays_in_weekend_nights,
    (payload->>'stays_in_week_nights')::int             as stays_in_week_nights,
    (payload->>'adults')::int                     as adults,
    (payload->>'children')::numeric::int                   as children,
    (payload->>'babies')::int                     as babies,
    (payload->>'meal')                    as meal,
    (payload->>'country')::text                 as country,
    (payload->>'market_segment')::text          as market_segment,
    (payload->>'distribution_channel')::text    as distribution_channel,
    (payload->>'is_repeated_guest')::int = 1             as is_repeated_guest,
    (payload->>'reserved_room_type')::text             as reserved_room_type,
    (payload->>'assigned_room_type')::text             as assigned_room_type,
    (payload->>'deposit_type')::text             as deposit_type,
    (payload->>'customer_type')::text             as customer_type,
    (payload->>'agent')::numeric::int                   as agent,
    (payload->>'company')::numeric::int                   as company,
    (payload->>'reservation_status')::text             as reservation_status,
    (payload->>'reservation_status_date')::date             as reservation_status_date,
    (payload->>'previous_cancellations')::int          as previous_cancellations,
    (payload->>'previous_bookings_not_canceled')::int  as previous_bookings_not_canceled,
(payload->>'booking_changes')::int                 as booking_changes,
(payload->>'days_in_waiting_list')::int            as days_in_waiting_list,
(payload->>'required_car_parking_spaces')::int     as required_car_parking_spaces,
(payload->>'total_of_special_requests')::int       as total_of_special_requests,

    ingested_at

from source