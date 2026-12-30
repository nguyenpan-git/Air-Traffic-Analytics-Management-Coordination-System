"""Great Expectations gate + z-score monitoring. Usage: gate.py silver|gold_audit

Exit code 1 when a blocking expectation fails, so Airflow stops before publishing.
z-score findings are recorded but do not block. Results go to serving.dq_results.
"""
import os
import statistics
import sys

import great_expectations as gx
import great_expectations.expectations as gxe
import psycopg2
import trino
from psycopg2.extras import execute_values

HOST = os.environ.get("TRINO_HOST", "trino")
DELAYS = ("carrier_delay_min", "weather_delay_min", "nas_delay_min", "security_delay_min", "late_aircraft_delay_min")
SUITES = {
    "silver": {
        "flights": [gxe.ExpectTableRowCountToBeBetween(min_value=1),
                    gxe.ExpectColumnValuesToNotBeNull(column="tail_number", mostly=0.95),
                    gxe.ExpectColumnValuesToBeBetween(column="crs_dep_time", min_value=0, max_value=2400),
                    gxe.ExpectColumnValuesToBeBetween(column="distance_miles", min_value=1, max_value=6000),
                    gxe.ExpectColumnValuesToMatchRegex(column="origin_iata", regex="^[A-Z0-9]{3}$")],
        "adsb_states": [gxe.ExpectTableRowCountToBeBetween(min_value=1),
                        gxe.ExpectColumnValuesToNotBeNull(column="icao24"),
                        gxe.ExpectColumnValuesToBeBetween(column="latitude", min_value=-90, max_value=90),
                        gxe.ExpectColumnValuesToBeBetween(column="longitude", min_value=-180, max_value=180),
                        gxe.ExpectColumnValuesToBeBetween(column="velocity_ms", min_value=0, max_value=700),
                        gxe.ExpectColumnValuesToBeInSet(column="source", value_set=["opensky-live", "opensky-replay", "synthetic"])],
        "runway_status": [gxe.ExpectColumnValuesToBeUnique(column="runway_id"),
                          gxe.ExpectColumnValuesToBeInSet(column="status", value_set=["OPEN", "CLOSED", "MAINTENANCE"])],
    },
    "gold_audit": {
        "fact_historical_flights": [
            gxe.ExpectTableRowCountToBeBetween(min_value=1),
            gxe.ExpectColumnValuesToNotBeNull(column="origin_key"), gxe.ExpectColumnValuesToNotBeNull(column="dest_key"),
            gxe.ExpectColumnMeanToBeBetween(column="arr_delay_min", min_value=-30, max_value=60),
            *[gxe.ExpectColumnValuesToBeBetween(column=c, min_value=0, max_value=5000) for c in DELAYS]],
        "fact_coordination_events": [gxe.ExpectColumnValuesToBeUnique(column="alert_id"),
                                     gxe.ExpectColumnValuesToBeBetween(column="duration_s", min_value=0)],
    },
}
VOLUME = {  # series to watch: newest points are compared with the ones before
    "silver": {"BTS flights per day": "SELECT CAST(flight_date AS varchar), count(*) FROM silver.flights GROUP BY 1 ORDER BY 1",
               "ADS-B rows per minute": """SELECT CAST(date_trunc('minute', event_ts) AS varchar), count(*) FROM silver.adsb_states
                   WHERE event_ts > current_timestamp - INTERVAL '3' HOUR AND event_ts < date_trunc('minute', current_timestamp)
                   GROUP BY 1 ORDER BY 1""",
               # Freshness: seconds between the aircraft's report and its arrival in Kafka
               "ADS-B delay per minute": """SELECT CAST(date_trunc('minute', kafka_ts) AS varchar),
                   avg(to_unixtime(kafka_ts) - CAST(json_extract_scalar(value, '$.last_contact') AS double)) FROM bronze.kafka_events
                   WHERE topic = 'adsb-events' AND json_extract_scalar(value, '$.source') <> 'synthetic'
                     AND kafka_ts > current_timestamp - INTERVAL '3' HOUR GROUP BY 1 ORDER BY 1"""},
    "gold_audit": {},
}


def outliers(series, limit=3.0):
    """Points more than `limit` standard deviations from the mean."""
    values = [v for _, v in series]
    if len(values) < 10 or not (sd := statistics.stdev(values)):
        return []
    mean = statistics.fmean(values)
    return [(k, v, round((v - mean) / sd, 1)) for k, v in series if abs(v - mean) / sd > limit]


def main(gate):
    results = []
    ctx = gx.get_context(mode="ephemeral")
    ctx.variables.progress_bars = {"globally": False}
    src = ctx.data_sources.add_sql("lake", connection_string=f"trino://gx@{HOST}:8080/lake/{gate}")
    for table, expectations in SUITES[gate].items():
        batch = src.add_table_asset(table, table_name=table, schema_name=gate).add_batch_definition_whole_table("all").get_batch()
        for e in expectations:
            r = batch.validate(e)
            name = f"{table}.{getattr(e, 'column', '')} {type(e).__name__}".replace(". ", " ")
            detail = str({k: v for k, v in r.result.items() if k in ("observed_value", "unexpected_count", "partial_unexpected_list")})
            if r.exception_info and any(getattr(x, "get", lambda *_: None)("raised_exception") for x in
                                        (r.exception_info, *(v for v in r.exception_info.values() if isinstance(v, dict)))):
                detail = str(r.exception_info)
            results.append((gate, name, bool(r.success), True, detail[:500]))
    con = trino.dbapi.connect(host=HOST, port=8080, user="gate", catalog="lake")
    for name, sql in VOLUME[gate].items():
        cur = con.cursor()
        cur.execute(sql)
        odd = outliers(cur.fetchall())
        results.append((gate, f"z-score {name}", not odd, False, str(odd[:5])))
    with psycopg2.connect(os.environ["POSTGRES_DSN"]) as pg, pg.cursor() as c:
        execute_values(c, "INSERT INTO serving.dq_results (gate, check_name, passed, blocking, details) VALUES %s", results)
    for _, name, ok, blocking, detail in results:
        print("PASS" if ok else "FAIL" if blocking else "WARN", name, "" if ok else detail)
    failed = [r for r in results if r[3] and not r[2]]
    print(f"{gate}: {len(results) - len(failed)}/{len(results)} without blocking failure")
    return 1 if failed else 0


if __name__ == "__main__":
    assert outliers([(i, 100 + i % 3) for i in range(30)] + [("spike", 500)]) and not outliers([(i, 100 + i % 3) for i in range(30)])
    if len(sys.argv) != 2 or sys.argv[1] not in SUITES:
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1]))
