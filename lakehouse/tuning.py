"""Spark tuning benchmark: AQE, broadcast join, salting. Writes docs/tuning_results.md.

Skew is artificial and stated in the report: every flight from one hub is repeated so one key dominates the join.
"""
import statistics
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RUNS = 3
SALTS = 16
spark = SparkSession.builder.appName("tuning").getOrCreate()
flights = spark.table("lake.silver.flights").select("origin_iata", "airline_iata", "tail_number", "arr_delay_min").cache()
airports = (spark.table("lake.silver.airports").where("iata IS NOT NULL").dropDuplicates(["iata"])
            .select(F.col("iata").alias("origin_iata"), "name", "elevation_m").cache())
hub = flights.groupBy("origin_iata").count().orderBy(F.desc("count")).first().origin_iata
skewed = flights.withColumn("copies", F.when(F.col("origin_iata") == hub, 40).otherwise(1)).withColumn("copy", F.explode(F.sequence(F.lit(1), "copies")))
skewed = skewed.drop("copies").withColumn("payload", F.sha2(F.concat_ws("|", "tail_number", "copy"), 256)).repartition(16).persist()
n, rows, dim = flights.count(), skewed.count(), airports.count()
top = skewed.where(F.col("origin_iata") == hub).count() / rows


def run(df, **conf):
    base = {"spark.sql.adaptive.enabled": "false", "spark.sql.autoBroadcastJoinThreshold": "-1", "spark.sql.shuffle.partitions": "64",
            "spark.sql.adaptive.skewJoin.enabled": "false"}
    for k, v in {**base, **{k.replace("__", "."): v for k, v in conf.items()}}.items():
        spark.conf.set(k, v)
    times = []
    for _ in range(RUNS):
        start = time.perf_counter()
        d = df()
        d.write.format("noop").mode("overwrite").save()
        times.append(time.perf_counter() - start)
    return statistics.median(times), min(times), max(times)


def stage_skew(df):
    """Rows in the largest shuffle partition / average, for the join key used."""
    sizes = [r["count"] for r in df.groupBy(F.spark_partition_id()).count().collect()]
    return max(sizes) / (sum(sizes) / 64)


join = lambda: skewed.join(airports, "origin_iata")
salted_left = skewed.withColumn("salt", (F.rand(7) * SALTS).cast("int"))
salted_right = airports.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(SALTS - 1))))
salted = lambda: salted_left.join(salted_right, ["origin_iata", "salt"])
agg = lambda: flights.groupBy("airline_iata").agg(F.avg("arr_delay_min"))
AQE = {"spark__sql__adaptive__enabled": "true"}

run(join)  # warm up
cases = [
    ("Aggregation, 64 shuffle partitions, AQE off", run(agg)),
    ("Aggregation, AQE on (partition coalescing)", run(agg, **AQE)),
    ("Skewed sort-merge join, no tuning", run(join)),
    ("Skewed sort-merge join, AQE skew join", run(join, **AQE, spark__sql__adaptive__skewJoin__enabled="true",
                                                   spark__sql__adaptive__skewJoin__skewedPartitionThresholdInBytes="8MB",
                                                   spark__sql__adaptive__advisoryPartitionSizeInBytes="8MB")),
    (f"Skewed sort-merge join, salted ({SALTS} salts)", run(salted)),
    ("Skewed join, broadcast", run(lambda: skewed.join(F.broadcast(airports), "origin_iata"))),
]
skew_plain, skew_salted = stage_skew(skewed.repartition(64, "origin_iata")), stage_skew(salted_left.repartition(64, "origin_iata", "salt"))
lines = ["# Kết quả Spark tuning", "",
         f"Đo bằng `lakehouse/tuning.py`, Spark `local[4]`, trung vị của {RUNS} lần. BTS: {n:,} chuyến; bảng join: {dim:,} sân bay.",
         f"Dữ liệu lệch được tạo có chủ đích: chuyến từ {hub} lặp 40 lần, thành {rows:,} dòng, trong đó {top:.0%} cùng một khóa.", "",
         "| Trường hợp | Trung vị (s) | Nhanh nhất – chậm nhất (s) |", "|---|---|---|"]
lines += [f"| {name} | {med:.2f} | {lo:.2f} – {hi:.2f} |" for name, (med, lo, hi) in cases]
lines += ["", f"Phân vùng lớn nhất so với trung bình: {skew_plain:.1f} lần khi không salt, {skew_salted:.1f} lần khi salt."]
print("\n".join(lines))
with open("/app/docs/tuning_results.md", "w", encoding="utf-8") as f:
    f.write("\n".join(lines) + "\n")
