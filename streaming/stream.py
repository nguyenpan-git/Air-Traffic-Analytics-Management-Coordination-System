"""Spark Structured Streaming: ADS-B + Debezium CDC -> Iceberg, serving tables and alerts.

Four queries in one application, each with its own checkpoint:
  bronze   every Kafka record of both sources -> lake.bronze.kafka_events (Iceberg sink, exactly once)
  ops      silver tables, dead letters, latest positions, slot/runway/ETA/congestion alerts
  density  aircraft within 50/100 km per sliding window
  holding  holding pattern per aircraft per sliding window
"""
import os
import time

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType
from pyspark.sql.window import Window

import rules

KAFKA = os.environ["KAFKA_BOOTSTRAP"]
CHECKPOINTS = "/checkpoints"
OPS_TYPES = ["RUNWAY_UNAVAILABLE", "SLOT_CONFLICT", "ETA_CONFLICT", "CONGESTION"]
ADSB_SCHEMA = """icao24 string, callsign string, origin_country string, time_position long, last_contact long,
  longitude double, latitude double, baro_altitude double, on_ground boolean, velocity double, true_track double,
  vertical_rate double, geo_altitude double, airport string, source string"""
CDC_TABLES = {  # primary key, columns
    "runway_status": ("runway_id", "runway_id string, airport_icao string, status string, reason string, updated_at timestamp"),
    "flight_schedules": ("flight_id", """flight_id string, callsign string, airline_icao string, origin_icao string,
        dest_icao string, scheduled_arrival timestamp, estimated_arrival timestamp, status string, updated_at timestamp"""),
    "runway_slots": ("slot_id", """slot_id string, flight_id string, callsign string, runway_id string, slot_type string,
        allocated_slot_time timestamp, slot_status string, updated_at timestamp"""),
    "gate_assignments": ("assignment_id", """assignment_id string, flight_id string, callsign string, airport_icao string,
        gate_code string, status string, updated_at timestamp"""),
}


def create_tables(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.bronze.kafka_events (topic string, partition int, offset bigint,
        kafka_ts timestamp, key string, value string) USING iceberg PARTITIONED BY (days(kafka_ts), topic)""")
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.silver.adsb_states (icao24 string, callsign string, airline_icao string,
        airport string, event_ts timestamp, latitude double, longitude double, altitude_m double, velocity_ms double,
        true_track double, vertical_rate double, on_ground boolean, distance_km double, inbound boolean, eta timestamp,
        source string) USING iceberg PARTITIONED BY (days(event_ts), airport)""")
    for table, (_, cols) in CDC_TABLES.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS lake.silver.{table} ({cols}, _lsn bigint) USING iceberg")


def parse_adsb(kafka):
    """Typed records plus reject_reason (null when the record is good)."""
    d = kafka.where("topic = 'adsb-events'").select(
        F.col("value").alias("raw"), F.from_json("value", ADSB_SCHEMA).alias("r")).select("raw", "r.*")
    d = d.select(
        "raw", F.lower(F.trim("icao24")).alias("icao24"), F.nullif(F.upper(F.trim("callsign")), F.lit("")).alias("callsign"),
        "airport", F.timestamp_seconds("last_contact").alias("event_ts"), "latitude", "longitude",
        F.coalesce("baro_altitude", "geo_altitude").alias("altitude_m"), F.col("velocity").alias("velocity_ms"),
        "true_track", "vertical_rate", F.coalesce("on_ground", F.lit(False)).alias("on_ground"), "source")
    prefix = F.regexp_extract(F.coalesce("callsign", F.lit("")), r"^([A-Z]{3})\d", 1)
    d = d.withColumn("airline_icao", F.nullif(prefix, F.lit("")))
    reason = (F.when(F.col("icao24").isNull() | F.col("event_ts").isNull() | F.col("airport").isNull(), "missing key")
              .when(F.col("latitude").isNull() | F.col("longitude").isNull(), "missing position")
              .when((F.abs("latitude") > 90) | (F.abs("longitude") > 180), "position out of range")
              .when((F.col("velocity_ms") < 0) | (F.col("velocity_ms") > 700), "velocity out of range")
              .when((F.col("altitude_m") < -500) | (F.col("altitude_m") > 25000), "altitude out of range"))
    return d.withColumn("reject_reason", reason)


def merge_cdc(spark, batch, table):
    """Apply the newest change per key. Replaying a batch or an old event changes nothing (LSN guard)."""
    pk, cols = CDC_TABLES[table]
    env = f"op string, before struct<{_ddl(cols)}>, after struct<{_ddl(cols)}>, source struct<lsn: bigint>"
    ev = (batch.where((F.col("topic") == f"ops.public.{table}") & F.col("value").isNotNull())  # null value = tombstone
          .select("offset", F.from_json("value", env).alias("e"))
          .select("offset", "e.op", F.col("e.source.lsn").alias("_lsn"),
                  F.expr("CASE WHEN e.op = 'd' THEN e.before ELSE e.after END").alias("r"))
          .select("offset", "op", "_lsn", "r.*"))
    newest = Window.partitionBy(pk).orderBy(F.desc("_lsn"), F.desc("offset"))
    ev.withColumn("rn", F.row_number().over(newest)).where("rn = 1").drop("rn", "offset").createOrReplaceTempView("changes")
    names = [c.strip().split()[0] for c in cols.split(",")] + ["_lsn"]
    ev.sparkSession.sql(f"""
        MERGE INTO lake.silver.{table} t USING changes s ON t.{pk} = s.{pk}
        WHEN MATCHED AND s.op = 'd' AND s._lsn >= t._lsn THEN DELETE
        WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET {', '.join(f't.{n} = s.{n}' for n in names)}
        WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT ({', '.join(names)}) VALUES ({', '.join('s.' + n for n in names)})""")


def _ddl(cols):
    return ", ".join(": ".join(c.split()) for c in cols.split(","))


def pg():
    return psycopg2.connect(os.environ["POSTGRES_DSN"])


def save_alerts(cur, alerts, types=None):
    """Open new alerts, refresh running ones. With types: also resolve those that are no longer true."""
    rows = [tuple(a[c] for c in rules.ALERT_COLS) for a in alerts]
    if rows:
        execute_values(cur, f"""INSERT INTO serving.alerts ({', '.join(rules.ALERT_COLS)}) VALUES %s
            ON CONFLICT (alert_key) WHERE resolved_at IS NULL
            DO UPDATE SET last_seen = now(), message = EXCLUDED.message, severity = EXCLUDED.severity""", rows)
    if types:
        cur.execute("""UPDATE serving.alerts SET resolved_at = now()
            WHERE resolved_at IS NULL AND alert_type = ANY(%s) AND alert_key <> ALL(%s)""", (types, [r[0] for r in rows]))


def make_ops(airports):
    def ops(batch, batch_id):
        started = time.time()
        spark = batch.sparkSession
        batch = batch.persist()
        try:
            topics = {r.topic for r in batch.select("topic").distinct().collect()}
            for table in CDC_TABLES:
                if f"ops.public.{table}" in topics:
                    merge_cdc(spark, batch, table)
            if "adsb-events" in topics:
                parsed = parse_adsb(batch).persist()
                bad = parsed.where("reject_reason IS NOT NULL")
                (bad.select(F.col("icao24").alias("key"), F.to_json(F.struct("reject_reason", "raw")).alias("value"))
                 .write.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("topic", "adsb-dlq").save())
                good = rules.enrich(parsed.where("reject_reason IS NULL").drop("raw", "reject_reason")
                                    .dropDuplicates(["icao24", "airport", "event_ts"]), airports).persist()
                write_states(spark, good)
                parsed.unpersist()
                good.unpersist()
            write_alerts(spark)
        finally:
            batch.unpersist()
        print(f"ops batch {batch_id}: {sorted(topics)} in {time.time() - started:.1f}s", flush=True)
    return ops


def write_states(spark, good):
    lo = good.agg(F.min("event_ts")).first()[0]
    if lo is None:
        return
    cols = spark.table("lake.silver.adsb_states").columns
    good.select(cols).createOrReplaceTempView("states")
    spark.sql(f"""MERGE INTO lake.silver.adsb_states t USING states s
        ON t.icao24 = s.icao24 AND t.airport = s.airport AND t.event_ts = s.event_ts AND t.event_ts >= TIMESTAMP '{lo}'
        WHEN NOT MATCHED THEN INSERT *""")
    keep = ["icao24", "airport", "callsign", "latitude", "longitude", "altitude_m", "velocity_ms", "true_track",
            "vertical_rate", "on_ground", "distance_km", "inbound", "eta", "event_ts", "source"]
    newest = Window.partitionBy("icao24", "airport").orderBy(F.desc("event_ts"))
    rows = good.withColumn("rn", F.row_number().over(newest)).where("rn = 1").select(keep).collect()
    with pg() as con, con.cursor() as cur:
        execute_values(cur, f"""INSERT INTO serving.aircraft_latest AS t ({', '.join(keep)}) VALUES %s
            ON CONFLICT (icao24, airport) DO UPDATE SET {', '.join(f'{c} = EXCLUDED.{c}' for c in keep[2:])}
            WHERE EXCLUDED.event_ts >= t.event_ts""", [tuple(r) for r in rows])
        cur.execute("DELETE FROM serving.aircraft_latest WHERE event_ts < now() - interval '1 hour'")
    con.close()


def write_alerts(spark):
    """Runs after ADS-B and after CDC batches, so a runway closure does not wait for the next position."""
    # From PostgreSQL, not Iceberg: silver.adsb_states gains a file per batch, so reading it here gets slower the longer the radar runs
    with pg() as con, con.cursor() as cur:
        cur.execute("""SELECT callsign, airport, distance_km, inbound, eta, source FROM serving.aircraft_latest
            WHERE event_ts > now() - interval '2 minutes'""")
        latest = cur.fetchall()
    con.close()
    positions = spark.createDataFrame(latest, "callsign string, airport string, distance_km double, inbound boolean, eta timestamp, source string")
    s = {t: spark.table(f"lake.silver.{t}") for t in CDC_TABLES}
    alerts = rules.operational_alerts(positions, s["runway_slots"], s["flight_schedules"], s["runway_status"],
                                      time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())).collect()
    with pg() as con, con.cursor() as cur:
        save_alerts(cur, alerts, OPS_TYPES)
    con.close()


def save_density(batch, _):
    rows = [tuple(r) for r in batch.collect()]
    if rows:
        with pg() as con, con.cursor() as cur:
            execute_values(cur, """INSERT INTO serving.tma_density VALUES %s ON CONFLICT (airport, window_start)
                DO UPDATE SET aircraft_50km = EXCLUDED.aircraft_50km, aircraft_100km = EXCLUDED.aircraft_100km""", rows)
        con.close()


def save_holding(batch, _):
    rows = batch.where("holding").orderBy(F.desc("window_end")).dropDuplicates(["icao24"]).collect()
    alerts = [dict(alert_key=f"HOLDING_PATTERN|{r.airport}|{r.icao24}", alert_type="HOLDING_PATTERN", severity="LOW",
                   airport=r.airport, runway_id=None, callsign=r.callsign, source=r.source,
                   message=f"{r.callsign or r.icao24} đang bay vòng chờ gần {r.airport}") for r in rows]
    with pg() as con, con.cursor() as cur:
        save_alerts(cur, alerts)
        cur.execute("""UPDATE serving.alerts SET resolved_at = now() WHERE resolved_at IS NULL
            AND alert_type = 'HOLDING_PATTERN' AND last_seen < now() - interval '3 minutes'""")
    con.close()


def main():
    spark = SparkSession.builder.appName("atc-stream").config("spark.sql.shuffle.partitions", "4").getOrCreate()
    create_tables(spark)
    airports = spark.table("lake.silver.airports").where("monitored").select("icao", "latitude", "longitude").cache()
    if airports.count() == 0:
        raise SystemExit("lake.silver.airports is empty: run lakehouse/batch.py reference first")

    def kafka(topics):
        return (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", topics)
                .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 20000)
                # false only for one recovery run, after Kafka deleted records that were never read
                .option("failOnDataLoss", os.environ.get("FAIL_ON_DATA_LOSS", "true")).load()
                .selectExpr("topic", "partition", "offset", "timestamp AS kafka_ts", "CAST(key AS STRING) AS key",
                            "CAST(value AS STRING) AS value"))

    both = ",".join(["adsb-events"] + [f"ops.public.{t}" for t in CDC_TABLES])
    (kafka(both).writeStream.queryName("bronze").format("iceberg").outputMode("append")
     .option("fanout-enabled", "true").option("checkpointLocation", f"{CHECKPOINTS}/bronze")
     .trigger(processingTime="20 seconds").toTable("lake.bronze.kafka_events"))

    (kafka(both).writeStream.queryName("ops").foreachBatch(make_ops(airports))
     .option("checkpointLocation", f"{CHECKPOINTS}/ops").trigger(processingTime="5 seconds").start())

    states = rules.enrich(parse_adsb(kafka("adsb-events")).where("reject_reason IS NULL"), airports)
    states = states.withWatermark("event_ts", "2 minutes")

    near = lambda km: F.approx_count_distinct(F.when(F.col("distance_km") <= km, F.col("icao24"))).cast("int")
    (states.where("NOT on_ground").groupBy(F.window("event_ts", "10 minutes", "1 minute").alias("w"), "airport")
     .agg(near(50).alias("n50"), near(100).alias("n100"))
     .select("airport", "w.start", "w.end", "n50", "n100")
     .writeStream.queryName("density").outputMode("update").foreachBatch(save_density)
     .option("checkpointLocation", f"{CHECKPOINTS}/density").trigger(processingTime="20 seconds").start())

    holding = F.udf(lambda pts: rules.is_holding([tuple(p) for p in pts]), BooleanType())
    (states.where("NOT on_ground")
     .groupBy(F.window("event_ts", "10 minutes", "2 minutes").alias("w"), "airport", "icao24")
     .agg(F.collect_set(F.struct(F.unix_timestamp("event_ts").alias("t"), "latitude", "longitude", "true_track",
                                 "vertical_rate", "altitude_m")).alias("pts"),
          F.max("callsign").alias("callsign"), F.max("source").alias("source"))
     .select("airport", "icao24", "callsign", "source", F.col("w.end").alias("window_end"), holding("pts").alias("holding"))
     .writeStream.queryName("holding").outputMode("update").foreachBatch(save_holding)
     .option("checkpointLocation", f"{CHECKPOINTS}/holding").trigger(processingTime="30 seconds").start())

    spark.streams.awaitAnyTermination()  # one failed query stops the app; Docker restarts it from the checkpoints


if __name__ == "__main__":
    main()
