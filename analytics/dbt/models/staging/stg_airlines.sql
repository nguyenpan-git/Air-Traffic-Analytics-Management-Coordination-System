-- OpenFlights reuses IATA codes: keep one airline per code, active and US first (BTS only has US carriers)
WITH ranked AS (
    SELECT *, row_number() OVER (PARTITION BY iata ORDER BY active DESC, (country = 'United States') DESC, icao NULLS LAST, name) AS rn
    FROM {{ source('silver', 'airlines') }}
    WHERE length(iata) = 2 AND iata <> '--'
)
SELECT r.iata AS airline_iata, coalesce(c.icao, r.icao) AS airline_icao, coalesce(c.name, r.name) AS airline_name, r.country
FROM ranked r
LEFT JOIN {{ ref('airline_corrections') }} c ON c.iata = r.iata
WHERE r.rn = 1
