"""Batch side of the platform.

ingest_bts (monthly, backfillable) --Asset silver.flights--> build_gold (quality gate, dbt, publish)
lake_maintenance (every 6 h)
"""
import json
import logging
import os
import urllib.request
from datetime import datetime, timedelta

from airflow.sdk import Asset, dag, task

SILVER_FLIGHTS = Asset("iceberg://lake/silver/flights")
GOLD = Asset("iceberg://lake/gold")
LINEAGE = os.environ.get("OPENLINEAGE_URL")  # set when Marquez runs
SPARK = "spark-submit --master 'local[4]' --driver-memory 2g " + (
    "--conf spark.extraListeners=io.openlineage.spark.agent.OpenLineageSparkListener "
    f"--conf spark.openlineage.transport.type=http --conf spark.openlineage.transport.url={LINEAGE} "
    "--conf spark.openlineage.namespace=atc " if LINEAGE else "") + "/app/lakehouse/batch.py"
TOOLS = "/opt/tools/venv/bin"
# Writable copies stay in /tmp: the project is mounted from the host. dbt-ol also sends lineage when Marquez is on.
DBT = (f"cd /app/analytics/dbt && export DBT_TARGET_PATH=/tmp/dbt-target DBT_LOG_PATH=/tmp/dbt-logs DBT_PROFILES_DIR=. PATH={TOOLS}:$PATH && "
       f"{'dbt-ol' if LINEAGE else 'dbt'}")


def on_failure(context):
    """Log the failure and, when DISCORD_WEBHOOK_URL is set, post it to the team channel."""
    log = logging.getLogger("atc.alert")
    ti, error = context["ti"], str(context.get("exception"))
    log.error("TASK FAILED %s run %s: %s", ti.task_id, context["run_id"], error)
    url = os.environ.get("DISCORD_WEBHOOK_URL")
    if not url:
        return
    text = f"❌ Airflow: tác vụ **{ti.task_id}** thất bại\nDAG: {ti.dag_id} | Lần chạy: {context['run_id']}\nLỗi: {error[:1000]}"
    body = json.dumps({"content": text, "allowed_mentions": {"parse": []}}).encode()
    # Discord rejects urllib's default User-Agent
    request = urllib.request.Request(url, body, {"Content-Type": "application/json", "User-Agent": "airflow-alert/1.0"})
    try:
        urllib.request.urlopen(request, timeout=10).close()
        log.info("Discord notified")
    except OSError as e:  # never log the URL: it is a secret
        log.error("Discord notification failed: %s %s", type(e).__name__, getattr(e, "code", ""))


ARGS = dict(retries=2, retry_delay=timedelta(seconds=30), on_failure_callback=on_failure, execution_timeout=timedelta(minutes=30))


@dag(schedule="@monthly", start_date=datetime(2026, 7, 1), end_date=datetime(2026, 9, 30), catchup=False, max_active_runs=1,
     default_args=ARGS, tags=["batch"])
def ingest_bts():
    """The logical date picks the month, so a re-run or backfill always loads the same data."""
    @task.bash(outlets=[SILVER_FLIGHTS])
    def load_month():
        return SPARK + " bts {{ logical_date.strftime('%Y-%m') }}"

    load_month()


@dag(schedule=[SILVER_FLIGHTS], start_date=datetime(2026, 1, 1), catchup=False, max_active_runs=1, default_args=ARGS, tags=["gold"])
def build_gold():
    @task.bash
    def sync_events():
        return SPARK + " events"

    @task.bash(retries=0)
    def source_freshness():
        # Warns when ADS-B is older than 1 h, never blocks: the history half runs without live data
        return f"{DBT.replace('dbt-ol', 'dbt')} source freshness"

    @task.bash(retries=0)
    def silver_gate():
        return f"{TOOLS}/python /app/analytics/quality/gate.py silver"

    @task.bash(retries=0)
    def dbt_build():
        # Marquez only keeps columns it knows, and dbt-ol reads them from the dbt docs catalog
        catalog = f"{DBT.replace('dbt-ol', 'dbt')} docs generate && " if LINEAGE else ""
        return f"{catalog}{DBT} build"

    @task.bash(retries=0)
    def gold_gate():
        return f"{TOOLS}/python /app/analytics/quality/gate.py gold_audit"

    @task.bash(outlets=[GOLD])
    def publish():
        return f"{DBT.replace('dbt-ol', 'dbt')} run-operation publish_gold"

    sync_events() >> source_freshness() >> silver_gate() >> dbt_build() >> gold_gate() >> publish()


@dag(schedule="0 */6 * * *", start_date=datetime(2026, 1, 1), catchup=False, max_active_runs=1, default_args=ARGS, tags=["ops"])
def lake_maintenance():
    @task.bash
    def compact_and_expire():
        return SPARK + " maintenance"

    compact_and_expire()


ingest_bts()
build_gold()
lake_maintenance()
