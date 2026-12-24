-- Grain: one alert, from first detection to resolution
SELECT alert_id, CAST(date_format(first_seen, '%Y%m%d') AS integer) AS date_key, airport AS airport_key,
    runway_id AS runway_key, alert_type, severity, callsign, source, message, first_seen, last_seen, resolved_at,
    date_diff('second', first_seen, coalesce(resolved_at, last_seen)) AS duration_s
FROM {{ source('silver', 'coordination_events') }}
