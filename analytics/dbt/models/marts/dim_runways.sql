SELECT r.runway_id AS runway_key, r.airport_icao, r.runway_ident, r.length_m, r.surface, r.heading_deg, r.latitude, r.longitude
FROM {{ source('silver', 'runways') }} r
JOIN {{ ref('dim_airports') }} a ON a.airport_key = r.airport_icao
