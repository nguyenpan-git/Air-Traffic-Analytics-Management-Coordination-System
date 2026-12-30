"""Evidence checks. Usage: verify.py bronze | silver | timetravel

bronze      every offset up to the newest one in bronze is there exactly once (run it after killing spark-stream).
            Gaps listed in data/known_gaps.txt ("topic partition first last" per line) are shown but accepted
silver      CDC silver tables equal the PostgreSQL source tables, including deletes
timetravel  position count now and in an older snapshot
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
print("VERIFIED" if ok else "MISMATCH")
sys.exit(not ok)
