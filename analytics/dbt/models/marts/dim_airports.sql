SELECT icao AS airport_key, icao, iata, name, municipality, iso_country, latitude, longitude, elevation_m, monitored
FROM {{ source('silver', 'airports') }}
WHERE iata IS NOT NULL OR monitored
