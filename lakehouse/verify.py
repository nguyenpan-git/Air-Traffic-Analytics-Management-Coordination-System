"""Evidence checks. Usage: verify.py bronze | silver | timetravel | schema

bronze      every offset up to the newest one in bronze is there exactly once (run it after killing spark-stream).
            Gaps listed in data/known_gaps.txt ("topic partition first last" per line) are shown but accepted
silver      CDC silver tables equal the PostgreSQL source tables, including deletes
timetravel  position count now and in an older snapshot
schema      add, rename and widen columns of a small copy of adsb_states without rewriting its data files
"""
import os
import sys

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("verify").getOrCreate()
ok = True
if sys.argv[1] == "bronze":
    known = set()
    path = os.path.join(os.environ.get("DATA_DIR", "/app/data"), "known_gaps.txt")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            known = {tuple(line.split()) for line in f if line.strip()}
    gaps = spark.sql("""SELECT topic, partition, prev + 1 AS first, offset - 1 AS last FROM (SELECT topic, partition, offset,
        lag(offset) OVER (PARTITION BY topic, partition ORDER BY offset) AS prev FROM lake.bronze.kafka_events)
        WHERE offset > prev + 1 ORDER BY 1, 2, 3""").collect()
    bad = set()
    for g in gaps:
        accepted = tuple(map(str, g)) in known
        if not accepted:
            bad.add((g.topic, g.partition))
        print("KNOWN GAP" if accepted else "GAP", g.topic, g.partition, f"offsets={g.first}..{g.last}")
    rows = spark.sql("""SELECT topic, partition, count(*) AS n, count(DISTINCT offset) AS distinct_n, min(offset) AS lo, max(offset) AS hi
        FROM lake.bronze.kafka_events GROUP BY 1, 2 ORDER BY 1, 2""").collect()
    for r in rows:
        good = r.n == r.distinct_n and (r.topic, r.partition) not in bad
        ok &= good
        print("OK  " if good else "FAIL", r.topic, r.partition, f"rows={r.n} distinct={r.distinct_n} offsets={r.lo}..{r.hi}")
elif sys.argv[1] == "silver":
    dsn = dict(p.split("=", 1) for p in os.environ["POSTGRES_DSN"].split())
    for t in ("runway_status", "flight_schedules", "runway_slots", "gate_assignments"):
        src = (spark.read.format("jdbc").option("url", f"jdbc:postgresql://{dsn['host']}/{dsn['dbname']}")
               .option("user", dsn["user"]).option("password", dsn["password"]).option("dbtable", f"public.{t}").load())
        dst = spark.table(f"lake.silver.{t}").select(src.columns)
        missing, extra = src.exceptAll(dst).count(), dst.exceptAll(src).count()
        ok &= missing == extra == 0
        print("OK  " if missing == extra == 0 else "FAIL", t, f"source={src.count()} missing={missing} extra={extra}")
elif sys.argv[1] == "timetravel":
    t = "lake.silver.adsb_states"
    snaps = spark.sql(f"SELECT snapshot_id, committed_at FROM {t}.snapshots ORDER BY committed_at").collect()
    old = snaps[len(snaps) // 2]
    count = lambda v="": spark.sql(f"SELECT count(*) FROM {t} {v}").first()[0]
    then, now = count(f"VERSION AS OF {old.snapshot_id}"), count()
    ok = then < now
    print(f"{len(snaps)} snapshots; at {old.committed_at} UTC: {then} rows; now: {now} rows")
elif sys.argv[1] == "schema":
    t = "lake.demo.schema_evolution"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.demo")
    # A copy: the streaming job keeps writing to the real table
    spark.sql(f"""CREATE OR REPLACE TABLE {t} USING iceberg AS SELECT callsign, distance_km, CAST(altitude_m AS int) AS altitude
        FROM lake.silver.adsb_states LIMIT 1000""")
    files = lambda: {r.file_path for r in spark.sql(f"SELECT file_path FROM {t}.files").collect()}
    total = lambda c: spark.sql(f"SELECT count(*), sum({c}) FROM {t}").first()
    old_files, old_total = files(), total("altitude")
    for change in ("ADD COLUMN squawk string", "RENAME COLUMN altitude TO altitude_m", "ALTER COLUMN altitude_m TYPE bigint"):
        spark.sql(f"ALTER TABLE {t} {change}")
        print("ALTER TABLE", change)
    untouched, same_values = files() == old_files, total("altitude_m") == old_total
    spark.sql(f"INSERT INTO {t} (callsign, distance_km, altitude_m, squawk) VALUES ('TEST002', 10.0, 3000000000, '7700')")
    old_rows, new_rows = (spark.sql(f"SELECT count(*) FROM {t} WHERE squawk IS {w} NULL").first()[0] for w in ("", "NOT"))
    ok = untouched and same_values and (old_rows, new_rows) == (old_total[0], 1) and old_files < files()
    print(f"data files untouched: {untouched}; old values unchanged: {same_values}; old rows with squawk = NULL: {old_rows}; new rows: {new_rows}")
    spark.sql(f"SELECT * FROM {t} ORDER BY squawk DESC NULLS LAST LIMIT 3").show()
    spark.sql(f"DROP TABLE {t} PURGE")
print("VERIFIED" if ok else "MISMATCH")
sys.exit(not ok)
