"""The Spark half of benchmark.py. Usage: spark_side.py jdbc | agg. Prints one JSON line starting with RESULT."""
import json
import os
import sys
import time
import urllib.request

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

job, runs, parallel = sys.argv[1], int(sys.argv[2]), json.loads(sys.argv[3])
spark = SparkSession.builder.appName(f"hadoop-benchmark-{job}").getOrCreate()
out = {}
if job == "jdbc":
    dsn = dict(p.split("=", 1) for p in os.environ["POSTGRES_DSN"].split())
    lo, hi = json.loads(sys.argv[4])

    def load(n):
        options = dict(url=f"jdbc:postgresql://{dsn['host']}/{dsn['dbname']}", user=dsn["user"], password=dsn["password"],
                       dbtable="bench.flights", fetchsize="10000")
        if n > 1:
            options.update(partitionColumn="id", lowerBound=str(lo), upperBound=str(hi + 1), numPartitions=str(n))
        spark.read.format("jdbc").options(**options).load().write.mode("overwrite").csv(f"/bench/spark_{n}")
else:
    def load(_):
        rows = spark.read.csv("/bench/flights", schema="""id bigint, flight_date string, airline string, flight_number string,
            tail_number string, origin string, dest string, dep_delay int, arr_delay int""")
        (rows.where("arr_delay IS NOT NULL").groupBy("origin").agg(F.count("*"), F.sum("arr_delay"))
         .write.mode("overwrite").csv("/bench/spark_agg", sep="\t"))

for n in parallel:
    out[n] = []
    for _ in range(runs):
        start = time.perf_counter()
        load(n)
        out[n].append(time.perf_counter() - start)
stages = json.load(urllib.request.urlopen(f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{spark.sparkContext.applicationId}/stages"))
last = max((s for s in stages if s["shuffleWriteBytes"]), key=lambda s: s["stageId"], default=None)
print("RESULT", json.dumps({"times": out, "shuffle": last and [last["shuffleWriteRecords"], last["shuffleWriteBytes"]]}))
