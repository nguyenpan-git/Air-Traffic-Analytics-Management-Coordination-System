"""Batch jobs. Usage: batch.py reference | bts YYYY-MM | events | maintenance

reference and bts: source file -> PostgreSQL (schemas reference, history) -> Spark JDBC -> Iceberg
"""
import csv
import gzip
import io
import json
import os
import sys
import tempfile
import urllib.request
import zipfile
from contextlib import closing
from datetime import datetime, timedelta, timezone

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATA = os.environ.get("DATA_DIR", "/app/data")
MONITORED = sorted({r.split("_")[0] for r in os.environ.get("ARRIVAL_RUNWAYS", "KSAN_27").split(",")})
BTS_URL = "https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{}.zip"
BTS_COLS = {  # BTS name: (silver name, type)
    "FlightDate": ("flight_date", "date"), "Reporting_Airline": ("airline_iata", "string"),
    "Tail_Number": ("tail_number", "string"), "Flight_Number_Reporting_Airline": ("flight_number", "string"),
    "Origin": ("origin_iata", "string"), "Dest": ("dest_iata", "string"),
    "CRSDepTime": ("crs_dep_time", "int"), "DepTime": ("dep_time", "int"), "DepDelay": ("dep_delay_min", "double"),
    "CRSArrTime": ("crs_arr_time", "int"), "ArrTime": ("arr_time", "int"), "ArrDelay": ("arr_delay_min", "double"),
    "Cancelled": ("cancelled", "double"), "CancellationCode": ("cancellation_code", "string"),
    "Diverted": ("diverted", "double"), "Distance": ("distance_miles", "double"),
    "CarrierDelay": ("carrier_delay_min", "double"), "WeatherDelay": ("weather_delay_min", "double"),
    "NASDelay": ("nas_delay_min", "double"), "SecurityDelay": ("security_delay_min", "double"),
    "LateAircraftDelay": ("late_aircraft_delay_min", "double"),
}
JDBC_PARTITIONS = 4  # one connection per core of local[4]; 8 were no faster (docs/jdbc_results.md)


def copy_csv(cur, table, columns, file, replace="true", null=""):
    """CSV -> PostgreSQL, every column as text. Rows matching the SQL condition `replace` are deleted first."""
    names = ", ".join(f'"{c.lower()}"' for c in columns)
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {table.split('.')[0]}")
    # UNLOGGED: can always be reloaded from the files, and WAL of a big load could push out the Debezium slot (2 GB limit)
    cur.execute(f"""CREATE UNLOGGED TABLE IF NOT EXISTS {table} (row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        {names.replace(",", " text,")} text)""")
    cur.execute(f"DELETE FROM {table} WHERE {replace}")
    cur.copy_expert(f"COPY {table} ({names}) FROM STDIN (FORMAT csv, NULL '{null}')", file)


def read_jdbc(spark, **options):
    dsn = dict(p.split("=", 1) for p in os.environ["POSTGRES_DSN"].split())
    return (spark.read.format("jdbc").option("url", f"jdbc:postgresql://{dsn['host']}/{dsn['dbname']}")
            .option("user", dsn["user"]).option("password", dsn["password"]).option("fetchsize", "10000").options(**options).load())


def reference_to_postgres():
    path = lambda f: f"{DATA}/reference/{f}"
    with closing(psycopg2.connect(os.environ["POSTGRES_DSN"])) as con, con, con.cursor() as cur:
        for name, opener in (("airports.csv", open), ("runways.csv", open), ("aircraft.csv.gz", gzip.open)):
            table = f"reference.{name.split('.')[0]}"
            cur.execute(f"DROP TABLE IF EXISTS {table}")  # a newer file may have other columns
            with opener(path(name), "rt", encoding="utf-8") as f:
                copy_csv(cur, table, next(csv.reader([f.readline()])), f)
        with open(path("airlines.dat"), encoding="utf-8") as f:
            copy_csv(cur, "reference.airlines", ["id", "name", "alias", "iata", "icao", "callsign", "country", "active"], f, null="\\N")
        with open(path("airspace.geojson"), encoding="utf-8") as f:
            areas = [{**a["properties"], "geometry": json.dumps(a["geometry"])} for a in json.load(f)["features"]]
        columns, rows = ["kind", "ident", "name", "sector", "lower_m", "upper_m", "geometry"], io.StringIO()
        csv.writer(rows).writerows([a[c] for c in columns] for a in areas)
        rows.seek(0)
        copy_csv(cur, "reference.airspaces", columns, rows)


def reference(spark):
    """OurAirports, OpenFlights, FAA -> silver.airports, runways (one row per runway end), airlines, aircraft, airspaces."""
    reference_to_postgres()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    source = lambda t: read_jdbc(spark, dbtable=f"reference.{t}").drop("row_id")
    num = lambda c, t="double": F.expr(f"try_cast({c} AS {t})")
    icao = F.coalesce(F.nullif("icao_code", F.lit("")), F.col("ident"))
    a = source("airports").where("type IN ('large_airport', 'medium_airport', 'small_airport')")
    (a.select(icao.alias("icao"), F.nullif("iata_code", F.lit("")).alias("iata"), "ident", "name", "municipality",
              "iso_country", num("latitude_deg").alias("latitude"), num("longitude_deg").alias("longitude"),
              (num("elevation_ft") * 0.3048).alias("elevation_m"), icao.isin(MONITORED).alias("monitored"))
     .where("latitude IS NOT NULL AND longitude IS NOT NULL").dropDuplicates(["icao"])
     .writeTo("lake.silver.airports").using("iceberg").createOrReplace())
    r = source("runways").where("closed = '0'")
    end = lambda p: r.select(
        F.concat_ws("_", "airport_ident", f"{p}_ident").alias("runway_id"), F.col("airport_ident").alias("airport_icao"),
        F.col(f"{p}_ident").alias("runway_ident"), (num("length_ft") * 0.3048).alias("length_m"), "surface",
        num(f"{p}_heading_degT").alias("heading_deg"), num(f"{p}_latitude_deg").alias("latitude"),
        num(f"{p}_longitude_deg").alias("longitude")).where(f"{p}_ident IS NOT NULL")
    (end("le").unionByName(end("he")).dropDuplicates(["runway_id"])
     .writeTo("lake.silver.runways").using("iceberg").createOrReplace())
    (source("airlines").where("length(iata) = 2 OR length(icao) = 3").select("name", "iata", "icao", "country", (F.col("active") == "Y").alias("active"))
     .writeTo("lake.silver.airlines").using("iceberg").createOrReplace())
    (source("aircraft").withColumn("year_built", num("year_built", "int")).withColumn("engines", num("engines", "int"))
     .withColumn("seats", num("seats", "int")).writeTo("lake.silver.aircraft").using("iceberg").createOrReplace())
    (source("airspaces").withColumn("lower_m", num("lower_m", "int")).withColumn("upper_m", num("upper_m", "int"))
     .writeTo("lake.silver.airspaces").using("iceberg").createOrReplace())
    for t in ("airports", "runways", "airlines", "aircraft", "airspaces"):
        print(f"silver.{t}: {spark.table(f'lake.silver.{t}').count()} rows")


def bts_to_postgres(month):
    """Download the month once, replace its rows in history.bts_flights. Returns the first and last row_id and the row count."""
    y, m = month.split("-")
    name = f"{y}_{int(m)}"
    path = f"{DATA}/bts/{name}.zip"
    if not os.path.exists(path):
        print(f"downloading {name}")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        urllib.request.urlretrieve(BTS_URL.format(name), path + ".part")
        os.replace(path + ".part", path)
    with zipfile.ZipFile(path) as z, tempfile.TemporaryFile("w+", encoding="utf-8", newline="") as picked:
        rows = csv.DictReader(io.TextIOWrapper(z.open(next(n for n in z.namelist() if n.endswith(".csv"))), "utf-8"))
        csv.writer(picked).writerows([*(r[c] for c in BTS_COLS), month] for r in rows)
        picked.seek(0)
        with closing(psycopg2.connect(os.environ["POSTGRES_DSN"])) as con, con, con.cursor() as cur:
            copy_csv(cur, "history.bts_flights", [*BTS_COLS, "load_month"], picked, replace=f"load_month = '{month}'")
            cur.execute("SELECT min(row_id), max(row_id), count(*) FROM history.bts_flights WHERE load_month = %s", (month,))
            return cur.fetchone()


def bts(spark, month):
    """One month of BTS on-time data -> PostgreSQL -> bronze (as received) -> silver (typed). Re-running replaces only that month."""
    datetime.strptime(month, "%Y-%m")
    first, last, loaded = bts_to_postgres(month)
    if not loaded:
        sys.exit(f"{month}: the BTS file has no flights")
    # The bounds only split the work between the connections; they never filter rows
    raw = read_jdbc(spark, dbtable=f"(SELECT * FROM history.bts_flights WHERE load_month = '{month}') AS m", partitionColumn="row_id",
                    lowerBound=first, upperBound=last + 1, numPartitions=JDBC_PARTITIONS).select(*BTS_COLS, "load_month")
    for ns in ("bronze", "silver"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{ns}")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS lake.bronze.bts_flights ({', '.join(c + ' string' for c in BTS_COLS)},
        load_month string) USING iceberg PARTITIONED BY (load_month)""")
    raw.writeTo("lake.bronze.bts_flights").overwritePartitions()
    copied = spark.table("lake.bronze.bts_flights").where(F.col("load_month") == month).count()
    if copied != loaded:
        sys.exit(f"{month}: PostgreSQL has {loaded} rows but bronze {copied}; silver was not changed")

    typed = spark.table("lake.bronze.bts_flights").where(F.col("load_month") == month).select(
        *[F.expr(f"try_cast(nullif(trim({c}), '') AS {t})").alias(n) for c, (n, t) in BTS_COLS.items()], "load_month")
    typed = (typed.withColumn("cancelled", F.col("cancelled") == 1).withColumn("diverted", F.col("diverted") == 1)
             .where("flight_date IS NOT NULL AND airline_iata IS NOT NULL AND flight_number IS NOT NULL "
                    "AND origin_iata IS NOT NULL AND dest_iata IS NOT NULL AND crs_dep_time IS NOT NULL")
             .dropDuplicates(["flight_date", "airline_iata", "flight_number", "origin_iata", "dest_iata", "crs_dep_time"]))
    ddl = ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in typed.schema)
    spark.sql(f"CREATE TABLE IF NOT EXISTS lake.silver.flights ({ddl}) USING iceberg PARTITIONED BY (load_month)")
    typed.writeTo("lake.silver.flights").overwritePartitions()
    typed_rows = spark.table("lake.silver.flights").where(F.col("load_month") == month).count()
    print(f"{month}: PostgreSQL {loaded} rows, bronze {copied} rows ({raw.rdd.getNumPartitions()} JDBC connections), silver {typed_rows} rows")


def events(spark):
    """serving.alerts (Postgres) -> silver.coordination_events, incremental on last change."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.silver.coordination_events (alert_id bigint, alert_type string,
        severity string, airport string, runway_id string, callsign string, source string, message string,
        first_seen timestamp, last_seen timestamp, resolved_at timestamp) USING iceberg""")
    since = spark.sql("SELECT coalesce(max(greatest(last_seen, resolved_at)), TIMESTAMP '1970-01-01') FROM lake.silver.coordination_events").first()[0]
    (read_jdbc(spark, query=f"""SELECT alert_id, alert_type, severity, airport, runway_id, callsign, source, message, first_seen,
        last_seen, resolved_at FROM serving.alerts WHERE greatest(last_seen, resolved_at) >= timestamptz '{since}+00'""")
     .createOrReplaceTempView("changed"))
    spark.sql("""MERGE INTO lake.silver.coordination_events t USING changed s ON t.alert_id = s.alert_id
        WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    print("silver.coordination_events:", spark.table("lake.silver.coordination_events").count(), "rows")


def maintenance(spark):
    """Compact the append-only streaming tables, then expire snapshots on every bronze and silver table.

    The CDC tables are not compacted: their MERGE rewrites files and would conflict with a running compaction.
    """
    tables = [f"{ns}.{r.tableName}" for ns in ("bronze", "silver") for r in spark.sql(f"SHOW TABLES IN lake.{ns}").collect()]
    keep = (datetime.now(timezone.utc) - timedelta(days=3)).strftime("%Y-%m-%d %H:%M:%S")
    files = lambda t: spark.sql(f"SELECT count(*) FROM lake.{t}.files").first()[0]
    for t in ("bronze.kafka_events", "silver.adsb_states"):
        if t in tables:
            before = files(t)
            spark.sql(f"CALL lake.system.rewrite_data_files(table => 'lake.{t}', options => map('min-input-files', '5'))")
            print(f"{t}: {before} -> {files(t)} data files")
    failed = []
    for t in tables:
        try:
            spark.sql(f"CALL lake.system.expire_snapshots(table => 'lake.{t}', older_than => TIMESTAMP '{keep}', retain_last => 10)")
            # 3 days is the procedure's default age: files of a running write are never touched.
            # Never rename a table and re-create the old name: both share one folder, and this call deletes the other's files.
            spark.sql(f"CALL lake.system.remove_orphan_files(table => 'lake.{t}', older_than => TIMESTAMP '{keep}', prefix_listing => true)")
        except Exception as e:  # one broken table must not stop the others; the job still ends as failed
            failed.append(t)
            print(f"FAILED {t}: {' '.join(str(e).split())[:300]}")
    print(f"expired snapshots older than {keep} on {len(tables) - len(failed)} of {len(tables)} tables")
    if failed:
        sys.exit(f"maintenance failed on: {', '.join(failed)}")


if __name__ == "__main__":
    jobs = {"reference": reference, "bts": bts, "events": events, "maintenance": maintenance}
    if len(sys.argv) < 2 or sys.argv[1] not in jobs:
        sys.exit(__doc__)
    spark = SparkSession.builder.appName(f"batch-{sys.argv[1]}").getOrCreate()
    jobs[sys.argv[1]](spark, *sys.argv[2:])
    spark.stop()
