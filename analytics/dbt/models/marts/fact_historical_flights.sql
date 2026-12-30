-- Grain: one scheduled flight leg (date, airline, flight number, origin, destination, scheduled departure)
{{ config(properties={"partitioning": "ARRAY['month(flight_date)']"}) }}
WITH airport AS (  -- a few IATA codes appear twice in OurAirports; keep one so the fact does not fan out
    SELECT iata, min_by(airport_key, length(airport_key) * 10 + if(iso_country = 'US', 0, 1)) AS airport_key
    FROM {{ ref('dim_airports') }} WHERE iata IS NOT NULL GROUP BY iata
    UNION ALL  -- Palm Beach was renamed PBI -> DJT; BTS rows still carry the old code
    SELECT 'PBI', airport_key FROM {{ ref('dim_airports') }}
    WHERE iata = 'DJT' AND NOT EXISTS (SELECT 1 FROM {{ ref('dim_airports') }} WHERE iata = 'PBI')
)
SELECT
    f.flight_date, CAST(date_format(f.flight_date, '%Y%m%d') AS integer) AS date_key,
    f.airline_iata AS airline_key, o.airport_key AS origin_key, d.airport_key AS dest_key,
    f.flight_number, f.tail_number, f.origin_iata, f.dest_iata, f.scheduled_departure_local, f.scheduled_departure_hour,
    f.dep_delay_min, f.arr_delay_min, f.cancelled, f.diverted, f.cancellation_code, f.distance_km,
    -- US DOT definition: on time = arrived less than 15 minutes late; cancelled and diverted flights have no value here
    CASE WHEN f.cancelled OR f.diverted THEN NULL ELSE f.arr_delay_min < 15 END AS on_time,
    CASE WHEN f.cancelled THEN NULL ELSE f.dep_delay_min < 15 END AS on_time_departure,
    f.carrier_delay_min, f.weather_delay_min, f.nas_delay_min, f.security_delay_min, f.late_aircraft_delay_min,
    coalesce(r.propagated_delay_min, 0) AS propagated_delay_min
FROM {{ ref('stg_flights') }} f
LEFT JOIN airport o ON o.iata = f.origin_iata
LEFT JOIN airport d ON d.iata = f.dest_iata
LEFT JOIN {{ ref('int_flight_rotation') }} r
    ON r.flight_date = f.flight_date AND r.airline_iata = f.airline_iata AND r.flight_number = f.flight_number
    AND r.origin_iata = f.origin_iata AND r.dest_iata = f.dest_iata
    AND r.scheduled_departure_local = f.scheduled_departure_local
