-- Knock-on delay: how much of the previous leg's arrival delay the same aircraft carried into this flight
WITH legs AS (
    SELECT *,
        lag(arr_delay_min) OVER same_aircraft AS prev_arr_delay_min,
        lag(dest_iata) OVER same_aircraft AS prev_dest_iata
    FROM {{ ref('stg_flights') }}
    WHERE tail_number IS NOT NULL AND NOT cancelled AND NOT diverted
    WINDOW same_aircraft AS (PARTITION BY tail_number, flight_date ORDER BY scheduled_departure_local, flight_number)
)
SELECT flight_date, airline_iata, flight_number, origin_iata, dest_iata, scheduled_departure_local, prev_arr_delay_min,
    CASE WHEN prev_dest_iata = origin_iata
         THEN greatest(least(prev_arr_delay_min, dep_delay_min), 0) ELSE 0 END AS propagated_delay_min
FROM legs
