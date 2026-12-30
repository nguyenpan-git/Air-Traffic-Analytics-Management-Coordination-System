"""Parallel Spark JDBC read benchmark: PostgreSQL -> Spark. Writes docs/jdbc_results.md.

The BTS flights are first copied to an UNLOGGED PostgreSQL table (no WAL, so the CDC slot does not grow), then read
with 1 to 8 connections split on the primary key. The table is dropped at the end.
"""
import os
import statistics
import time

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RUNS = 3
COLS = ["flight_date", "airline_iata", "flight_number", "tail_number", "origin_iata", "dest_iata", "dep_delay_min", "arr_delay_min"]
spark = SparkSession.builder.appName("jdbc-benchmark").getOrCreate()
dsn = dict(p.split("=", 1) for p in os.environ["POSTGRES_DSN"].split())
jdbc = dict(url=f"jdbc:postgresql://{dsn['host']}/{dsn['dbname']}", user=dsn["user"], password=dsn["password"])


def execute(sql):
    con = psycopg2.connect(os.environ["POSTGRES_DSN"])
    try:
        with con, con.cursor() as cur:
            cur.execute(sql)
            return cur.fetchone() if cur.description else None
    finally:
        con.close()


def read(partitions):
    options = dict(jdbc, dbtable="bench.flights", fetchsize="10000")
    if partitions > 1:
        # The bounds only decide the split; rows outside them would still be read
        options.update(partitionColumn="id", lowerBound=str(lo), upperBound=str(hi + 1), numPartitions=str(partitions))
    return spark.read.format("jdbc").options(**options).load()


def check(df):
    return tuple(df.agg(F.count("*"), F.countDistinct("id"), F.sum("id"), F.sum("arr_delay_min")).first())


execute("""CREATE SCHEMA IF NOT EXISTS bench; DROP TABLE IF EXISTS bench.flights;
    CREATE UNLOGGED TABLE bench.flights (id bigint, flight_date date, airline_iata text, flight_number text, tail_number text,
        origin_iata text, dest_iata text, dep_delay_min float8, arr_delay_min float8)""")
try:
    flights = spark.table("lake.silver.flights").select(*COLS).rdd.zipWithIndex().map(lambda r: (r[1] + 1, *r[0]))
    schema = "id bigint, " + ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in spark.table("lake.silver.flights").select(*COLS).schema)
    (spark.createDataFrame(flights, schema).write.format("jdbc").options(**jdbc, dbtable="bench.flights", batchsize="10000").mode("append").save())
    execute("ALTER TABLE bench.flights ADD PRIMARY KEY (id)")
    execute("ANALYZE bench.flights")
    lo, hi, n = execute("SELECT min(id), max(id), count(*) FROM bench.flights")
    expected = (n, n, n * (n + 1) // 2, execute("SELECT sum(arr_delay_min) FROM bench.flights")[0])
    read(1).write.format("noop").mode("overwrite").save()  # warm up
    results = []
    for partitions in (1, 2, 4, 8):
        times = []
        for _ in range(RUNS):
            start = time.perf_counter()
            read(partitions).write.format("noop").mode("overwrite").save()
            times.append(time.perf_counter() - start)
        got = check(read(partitions))
        assert got == expected, f"{partitions} partitions: {got} != {expected}"
        results.append((partitions, statistics.median(times), min(times), max(times)))
        print(results[-1], flush=True)
finally:
    execute("DROP SCHEMA bench CASCADE")
base = results[0][1]
lines = ["# Kết quả đọc PostgreSQL song song bằng Spark JDBC", "",
         f"Đo bằng `lakehouse/jdbc_benchmark.py`, Spark `local[4]`, trung vị của {RUNS} lần. Bảng nguồn: {n:,} chuyến bay BTS trong PostgreSQL.",
         f"`partitionColumn=id`, `lowerBound={lo}`, `upperBound={hi + 1}`, `fetchsize=10000`.", "",
         "| numPartitions | Trung vị (s) | Nhanh nhất – chậm nhất (s) | So với 1 kết nối |", "|---|---|---|---|"]
lines += [f"| {p} | {med:.2f} | {a:.2f} – {b:.2f} | {base / med:.1f} lần |" for p, med, a, b in results]
lines += ["", "Mọi trường hợp đều đọc đủ số dòng, không trùng `id`, và tổng `arr_delay_min` khớp với PostgreSQL."]
print("\n".join(lines))
with open("/app/docs/jdbc_results.md", "w", encoding="utf-8") as f:
    f.write("\n".join(lines) + "\n")
