"""One transaction per complete warehouse refresh. Only curated, scalar gold columns."""

import psycopg2, json
from psycopg2.extras import execute_values
from sbetl.core import Path, cfg, cli, exists, os, read

keys = dict(
    watch_time_daily="day title_id language",
    active_users="day",
    top_titles="day language rank",
    ad_delivery="day hour",
    campaign_daily="day campaign_id",
    revenue_reconciliation="user_id gateway event_type amount event_ts first_payment",
    royalties="quarter partner_id",
    dq_metrics="day rule",
    restatement="month metric",
    episodes="title season episode_no",
    lag="topic partition",
    stream_metrics="query batch observed",
    freshness="dataset",
    churn="churn",
    recon_player_daily="day arrival source",
)
keys.update(trending="id", alerts="id")


def connect():
    if os.getenv("DATABASE_URL"):
        return psycopg2.connect(os.environ["DATABASE_URL"])
    w = cfg["warehouse"]
    return psycopg2.connect(
        w["url"].replace("jdbc:", ""), user=w["user"], password=w["password"]
    )


def load(c, name, df):
    types = {
        "string": "text",
        "date": "date",
        "timestamp": "timestamp",
        "int": "integer",
        "bigint": "bigint",
        "double": "double precision",
        "boolean": "boolean",
    }
    cols = [f'"{k}"' for k in df.columns]
    ddl = ",".join(f'"{k}" ' + types.get(t, "numeric") for k, t in df.dtypes)
    c.execute(f"CREATE TABLE IF NOT EXISTS {name} (row_id text primary key,{ddl})")
    c.execute(f"CREATE TEMP TABLE stage (LIKE {name}) ON COMMIT DROP")

    def records():
        for r in df.toLocalIterator():
            ident = json.dumps([r[k] for k in keys[name].split()], default=str)
            yield (ident, *r)

    execute_values(c, "INSERT INTO stage VALUES %s", records(), page_size=2000)
    updates = ",".join(f"{k}=excluded.{k}" for k in cols)
    c.execute(
        f"INSERT INTO {name} SELECT * FROM stage ON CONFLICT(row_id) DO UPDATE SET {updates}"
    )
    c.execute(
        f"DELETE FROM {name} p WHERE NOT EXISTS (SELECT 1 FROM stage s WHERE s.row_id=p.row_id)"
    )
    c.execute("DROP TABLE stage")


def run(s, a):
    with connect() as db, db.cursor() as c:
        for name in keys:
            if name in ("trending", "alerts") and not exists("gold." + name):
                continue
            print("Serving", name, flush=True)
            load(c, name, read(s, "gold." + name))
        c.execute(Path("sql/warehouse.sql").read_text())
    from dashboard.export import export

    export()


if __name__ == "__main__":
    cli(run)
