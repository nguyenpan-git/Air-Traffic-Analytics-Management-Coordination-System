SELECT
    flight_date, airline_iata, flight_number, tail_number, origin_iata, dest_iata,
    {{ hhmm('flight_date', 'crs_dep_time') }} AS scheduled_departure_local,
    crs_dep_time / 100 % 24 AS scheduled_departure_hour,
    dep_delay_min, arr_delay_min, cancelled, diverted, cancellation_code, distance_miles * 1.609344 AS distance_km,
    coalesce(carrier_delay_min, 0) AS carrier_delay_min, coalesce(weather_delay_min, 0) AS weather_delay_min,
    coalesce(nas_delay_min, 0) AS nas_delay_min, coalesce(security_delay_min, 0) AS security_delay_min,
    coalesce(late_aircraft_delay_min, 0) AS late_aircraft_delay_min
FROM {{ source('silver', 'flights') }}
