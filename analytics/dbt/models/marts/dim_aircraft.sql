SELECT f.tail_number AS aircraft_key, a.icao24, a.manufacturer, a.model, a.year_built, a.engines, a.seats
FROM (SELECT DISTINCT tail_number FROM {{ ref('stg_flights') }} WHERE tail_number IS NOT NULL) f
LEFT JOIN {{ source('silver', 'aircraft') }} a  -- some carriers leave out the leading N
    ON a.tail_number = 'N' || regexp_replace(f.tail_number, '^N', '')
