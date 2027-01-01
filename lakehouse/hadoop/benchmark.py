"""Sqoop vs Spark JDBC, and MapReduce Hadoop Streaming vs PySpark, on the BTS flights. Writes docs/hadoop_results.md.

Starts HDFS and YARN inside this container, so nothing is left behind. Needs PostgreSQL and the files in data/bts.
"""
import csv
import glob
import io
import json
import os
import re
import statistics
import subprocess
import sys
import time
import zipfile

import psycopg2

RUNS = int(os.environ.get("RUNS", 3))
MONTHS = int(os.environ.get("MONTHS", 99))  # 1 for a quick try
PARALLEL = [1, 2, 4, 8]
COLS = ["FlightDate", "Reporting_Airline", "Flight_Number_Reporting_Airline", "Tail_Number", "Origin", "Dest", "DepDelay", "ArrDelay"]
JAVA = {**os.environ, "JAVA_HOME": "/opt/java11", "HADOOP_HOME": "/opt/hadoop", "HADOOP_COMMON_HOME": "/opt/hadoop", "HADOOP_MAPRED_HOME": "/opt/hadoop",
        "PATH": "/opt/java11/bin:/opt/hadoop/bin:" + os.environ["PATH"]}
SQOOP = {**JAVA, "HADOOP_CLASSPATH": "/opt/sqoop-first/*", "HADOOP_USER_CLASSPATH_FIRST": "true"}
CONF = {
    "core-site": {"fs.defaultFS": "hdfs://localhost:9000"},
    "hdfs-site": {"dfs.replication": 1, "dfs.blocksize": "32m", "dfs.namenode.name.dir": "/tmp/nn", "dfs.datanode.data.dir": "/tmp/dn"},
    # 8 map tasks of 512 MB plus the application master fit; 4 CPUs like Spark local[4]
    "yarn-site": {"yarn.nodemanager.aux-services": "mapreduce_shuffle", "yarn.nodemanager.resource.memory-mb": 4608,
                  "yarn.scheduler.minimum-allocation-mb": 256, "yarn.nodemanager.vmem-check-enabled": "false"},
    "mapred-site": {"mapreduce.framework.name": "yarn", "yarn.app.mapreduce.am.resource.mb": 512, "yarn.app.mapreduce.am.command-opts": "-Xmx384m",
                    "mapreduce.map.memory.mb": 512, "mapreduce.reduce.memory.mb": 512, "mapred.child.java.opts": "-Xmx384m",
                    "mapreduce.application.classpath": "/opt/hadoop/share/hadoop/mapreduce/*:/opt/hadoop/share/hadoop/mapreduce/lib/*"}}


def sh(*cmd, env=JAVA):
    r = subprocess.run(cmd, env=env, capture_output=True, text=True)
    if r.returncode:
        sys.exit(f"FAILED: {' '.join(cmd[:4])}\n{(r.stdout + r.stderr)[-4000:]}")
    return r.stdout + r.stderr


def timed(*cmd, env=JAVA):
    sh("hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", cmd[-1])  # the last argument is the output folder
    start = time.perf_counter()
    log = sh(*cmd, env=env)
    return time.perf_counter() - start, log


def start_hadoop():
    for name, values in CONF.items():
        with open(f"/opt/hadoop/etc/hadoop/{name}.xml", "w") as f:
            f.write("<configuration>" + "".join(f"<property><name>{k}</name><value>{v}</value></property>" for k, v in values.items()) + "</configuration>")
    with open("/opt/hadoop/etc/hadoop/hadoop-env.sh", "a") as f:
        f.write("\nexport JAVA_HOME=/opt/java11 HADOOP_HEAPSIZE_MAX=384m HADOOP_LOG_DIR=/tmp/hadoop-logs\n")
    sh("hdfs", "namenode", "-format", "-nonInteractive")
    for tool, daemon in (("hdfs", "namenode"), ("hdfs", "datanode"), ("yarn", "resourcemanager"), ("yarn", "nodemanager")):
        sh(tool, "--daemon", "start", daemon)
    sh("hdfs", "dfsadmin", "-safemode", "wait")
    for _ in range(60):
        if "RUNNING" in subprocess.run(["yarn", "node", "-list"], env=JAVA, capture_output=True, text=True).stdout:
            return
        time.sleep(1)
    sys.exit("YARN has no running node")


def flights_csv(path):
    """One CSV for PostgreSQL and HDFS, so every tool gets the same rows."""
    n = 0
    with open(path, "w", newline="") as out:
        for name in sorted(glob.glob("/app/data/bts/*.zip"))[:MONTHS]:
            with zipfile.ZipFile(name) as z:
                rows = csv.DictReader(io.TextIOWrapper(z.open(next(m for m in z.namelist() if m.endswith(".csv"))), "utf-8"))
                for r in rows:
                    n += 1
                    values = [r[c] for c in COLS]
                    values[6:] = [str(int(float(v))) if v else "" for v in values[6:]]
                    out.write(",".join([str(n), *values]) + "\n")
    if not n:
        sys.exit("data/bts is empty: load the BTS months first (setup.ps1 history)")
    return n


def summary(folder):
    """rows, sum of id, flights with a delay, sum of delay of a CSV folder on HDFS"""
    n = ids = known = delay = 0
    with subprocess.Popen(["hdfs", "dfs", "-cat", f"{folder}/part*"], env=JAVA, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True) as p:
        for line in p.stdout:
            f = line.rstrip("\n").split(",")
            n, ids = n + 1, ids + int(f[0])
            if f[8].strip('"'):
                known, delay = known + 1, delay + int(f[8])
    return n, ids, known, delay


def answer(folder):
    """airport -> (flights, delay), whatever the order and number of part files"""
    text = subprocess.run(["hdfs", "dfs", "-cat", f"{folder}/part*"], env=JAVA, capture_output=True, text=True, check=True).stdout
    return sorted(text.splitlines())


def spark(job, runs, parallel, *extra):
    env = {**os.environ, "HADOOP_CONF_DIR": "/opt/hadoop/etc/hadoop"}
    start = time.perf_counter()
    log = sh("/opt/spark/bin/spark-submit", "--master", "local[4]", "--driver-memory", "2g", "--conf", "spark.hadoop.fs.defaultFS=hdfs://localhost:9000",
             "--conf", "spark.sql.files.maxPartitionBytes=32m", "/opt/benchmark/spark_side.py", job, str(runs), json.dumps(parallel), *extra, env=env)
    return time.perf_counter() - start, json.loads(re.search(r"^RESULT (.*)$", log, re.M).group(1))


def pg(sql, file=None):
    con = psycopg2.connect(os.environ["POSTGRES_DSN"])
    try:
        with con, con.cursor() as cur:
            cur.copy_expert(sql, file) if file else cur.execute(sql)
    finally:
        con.close()


def row(name, times, *more):
    print(name, [round(t, 1) for t in times], *more, flush=True)
    return f"| {name} | {statistics.median(times):.1f} | {min(times):.1f} – {max(times):.1f} |" + "".join(f" {m} |" for m in more)


dsn = dict(p.split("=", 1) for p in os.environ["POSTGRES_DSN"].split())
with open("/tmp/pw", "w") as f:
    f.write(dsn["password"])
n = flights_csv("/tmp/flights.csv")
print(n, "flights", flush=True)
start_hadoop()
sh("hdfs", "dfs", "-mkdir", "-p", "/bench/flights")
sh("hdfs", "dfs", "-put", "/tmp/flights.csv", "/bench/flights/part-0.csv")
expected = summary("/bench/flights")
assert expected[:2] == (n, n * (n + 1) // 2)

load_rows, mr_rows = [], []
pg("""CREATE SCHEMA IF NOT EXISTS bench; DROP TABLE IF EXISTS bench.flights;
    CREATE UNLOGGED TABLE bench.flights (id bigint, flight_date text, airline text, flight_number text, tail_number text,
        origin text, dest text, dep_delay int, arr_delay int)""")
try:
    with open("/tmp/flights.csv") as f:
        pg("COPY bench.flights FROM STDIN WITH (FORMAT csv)", f)
    pg("ALTER TABLE bench.flights ADD PRIMARY KEY (id); ANALYZE bench.flights")
    for m in PARALLEL:
        times = [timed("/opt/sqoop/bin/sqoop", "import", "--connect", f"jdbc:postgresql://{dsn['host']}/{dsn['dbname']}?currentSchema=bench",
                       "--username", dsn["user"], "--password-file", "file:///tmp/pw", "--table", "flights", "--split-by", "id", "-m", str(m),
                       "--fetch-size", "10000", "--null-string", "", "--null-non-string", "", "--outdir", "/tmp/sqoop-src",
                       "--target-dir", f"/bench/sqoop_{m}", env=SQOOP)[0] for _ in range(RUNS)]
        assert summary(f"/bench/sqoop_{m}") == expected, f"sqoop -m {m} lost or changed rows"
        load_rows.append(row(f"Sqoop, `-m {m}`", times))
    _, result = spark("jdbc", RUNS, PARALLEL, json.dumps([1, n]))
    for m in PARALLEL:
        assert summary(f"/bench/spark_{m}") == expected, f"spark {m} lost or changed rows"
        load_rows.append(row(f"Spark JDBC, `numPartitions={m}`", result["times"][str(m)]))
finally:
    pg("DROP SCHEMA bench CASCADE")

answers = {}
counter = lambda log, name: int(re.search(rf"{name}=(\d+)", log).group(1))
for name, combiner in (("MapReduce, không combiner", []), ("MapReduce, có combiner", ["-combiner", "python3 reducer.py"])):
    runs = [timed("hadoop", "jar", glob.glob("/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar")[0], "-files",
                  "/opt/benchmark/mapper.py,/opt/benchmark/reducer.py", "-mapper", "python3 mapper.py", *combiner, "-reducer", "python3 reducer.py",
                  "-input", "/bench/flights", "-output", "/bench/mr") for _ in range(RUNS)]
    log = runs[-1][1]
    mr_rows.append(row(name, [t for t, _ in runs], f"{counter(log, 'Reduce input records'):,}", f"{counter(log, 'Reduce shuffle bytes') / 1024:,.0f}"))
    answers[name] = answer("/bench/mr")
wall, result = zip(*[spark("agg", 1, [0]) for _ in range(RUNS)])
records, size = result[-1]["shuffle"]
mr_rows.append(row("PySpark, kể cả khởi động Spark", wall, f"{records:,}", f"{size / 1024:,.0f}"))
mr_rows.append(row("PySpark, chỉ tính job", [r["times"]["0"][0] for r in result], f"{records:,}", f"{size / 1024:,.0f}"))
answers["spark"] = answer("/bench/spark_agg")
first = answers["spark"]
assert first and all(a == first for a in answers.values()), {k: a[:3] for k, a in answers.items()}
assert sum(int(line.split("\t")[1]) for line in first) == expected[2]

lines = ["# Sqoop so với Spark JDBC, MapReduce so với PySpark", "",
         f"Đo bằng `lakehouse/hadoop/benchmark.py`: {n:,} chuyến bay BTS, trung vị của {RUNS} lần. Một máy, HDFS và YARN chạy trong cùng container",
         "với Spark `local[4]`. Đây là so sánh trên dữ liệu nhỏ: phần lớn thời gian của Hadoop là khởi động tiến trình cho từng tác vụ.", "",
         "## Chép bảng PostgreSQL sang HDFS (CSV)", "",
         "| Cách nạp | Trung vị (s) | Nhanh nhất – chậm nhất (s) |", "|---|---|---|", *load_rows, "",
         "Sqoop tính cả job (sinh code Java, xin tài nguyên YARN). Spark JDBC chỉ tính phần đọc và ghi, trong một phiên Spark đã mở.",
         "Tăng `-m` làm Sqoop chậm đi: mỗi tác vụ map là một tiến trình Java mới, và 8 tiến trình tranh nhau 4 CPU. Spark chia việc cho các luồng trong một tiến trình đã mở.",
         "Dữ liệu trên HDFS của từng cấu hình đều khớp file gốc: số dòng, tổng `id`, số chuyến có độ trễ và tổng độ trễ.", "",
         "## Đếm chuyến và cộng độ trễ theo sân bay đi", "",
         "| Cách tính | Trung vị (s) | Nhanh nhất – chậm nhất (s) | Bản ghi qua shuffle | Shuffle (KB) |", "|---|---|---|---|---|", *mr_rows, "",
         "Combiner cộng dồn ngay sau map nên giảm số bản ghi phải chuyển sang reducer. Spark tự làm việc này (partial aggregation).",
         f"Các cách đều ra cùng kết quả cho {len(first)} sân bay."]
print("\n".join(lines))
with open(os.environ.get("REPORT", "/app/docs/hadoop_results.md"), "w", encoding="utf-8") as f:
    f.write("\n".join(lines) + "\n")
