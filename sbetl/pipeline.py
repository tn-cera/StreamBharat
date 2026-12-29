import importlib
from sbetl.core import cli, os

jobs = "batch_master backfill_player bronze_ingest clean silver_player subscription_state sessions ad_matching quality gold_watch_time gold_revenue monitoring check serve_postgres".split()


def run(s, a):
    for name in os.getenv("JOBS", " ".join(jobs)).split():
        print("Starting", name, flush=True)
        importlib.import_module("sbetl.jobs." + name).run(s, a)
        s.catalog.clearCache()


if __name__ == "__main__":
    cli(run)
