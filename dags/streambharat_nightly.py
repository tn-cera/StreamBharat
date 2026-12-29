from datetime import timedelta
import pendulum, logging
from airflow import DAG
from sb_stack_check import spark_task


def late(**kwargs):
    logging.error(
        "StreamBharat missed the warehouse deadline. Check Spark and quality gates."
    )


with DAG(
    "streambharat_nightly",
    start_date=pendulum.datetime(2026, 7, 1, tz="Asia/Kolkata"),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    sla_miss_callback=late,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=3),
        "execution_timeout": timedelta(minutes=50),
        "sla": timedelta(hours=2),
    },
) as dag:
    prev = None
    for name in "batch_master backfill_player bronze_ingest clean silver_player subscription_state sessions ad_matching quality gold_watch_time gold_revenue monitoring check serve_postgres".split():
        cmd = "python -m sbetl.jobs." + name
        if name in (
            "backfill_player",
            "silver_player",
            "sessions",
            "ad_matching",
            "quality",
            "gold_watch_time",
            "check",
            "gold_revenue",
        ):
            cmd += ' --date {{ dag_run.conf.get("date", ds) }}'
        if name == "check":
            cmd = 'env FORCE_FAIL={{ dag_run.conf.get("fail",0)|int }} ' + cmd
        task = spark_task(name, cmd)
        if prev is not None:
            prev >> task
        prev = task
