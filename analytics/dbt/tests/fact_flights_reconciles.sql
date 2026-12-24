-- The fact must keep exactly the silver rows: joins may neither drop nor duplicate flights
SELECT s.n AS silver_rows, g.n AS gold_rows
FROM (SELECT count(*) AS n FROM {{ source('silver', 'flights') }}) s
CROSS JOIN (SELECT count(*) AS n FROM {{ ref('fact_historical_flights') }}) g
WHERE s.n <> g.n
