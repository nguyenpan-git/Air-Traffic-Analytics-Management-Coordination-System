SELECT airline_iata AS airline_key, airline_iata, airline_icao, airline_name, country FROM {{ ref('stg_airlines') }}
