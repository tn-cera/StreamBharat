from pyspark.sql import Window as W  # noqa: F401
import argparse, os
from pathlib import Path
from datetime import date
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from sbetl.common.config import load_config
from sbetl.common.spark import get_spark

cfg = load_config()
topics = cfg["kafka"]["topics"]
broker = cfg["kafka"]["bootstrap"]
lake = Path("lake").resolve()
raw = Path("data/raw").resolve()


def path(t):
    return str(lake / t.replace(".", "/"))


def read(s, t):
    return s.read.format("delta").load(path(t))


def exists(t):
    return Path(path(t), "_delta_log").exists()


def save(df, t, day=None, col="day"):
    print("Writing", t, flush=True)
    if day:
        df = df.filter(F.col(col) == day)
    w = df.write.format("delta").mode("overwrite")
    if day and exists(t):
        w = w.option("replaceWhere", f"{col} = DATE '{day}'")
    else:
        w = w.option("overwriteSchema", "true")
    w.save(path(t))
    return read(df.sparkSession, t)


def merge(df, t, keys, update=False):
    if not exists(t):
        return save(df, t)
    m = (
        DeltaTable.forPath(df.sparkSession, path(t))
        .alias("a")
        .merge(df.alias("b"), " AND ".join(f"a.{k}=b.{k}" for k in keys.split()))
    )
    if update:
        m = m.whenMatchedUpdateAll()
    m.whenNotMatchedInsertAll().execute()
    return read(df.sparkSession, t)


def stream(s, name):
    return (
        s.readStream.format("kafka")
        .options(
            **{
                "kafka.bootstrap.servers": broker,
                "subscribe": topics[name],
                "startingOffsets": "earliest",
                "includeHeaders": "true",
                "maxOffsetsPerTrigger": os.getenv("MAX_OFFSETS", "100000"),
            }
        )
        .load()
    )


def start(w, name, continuous=False, interval="30 seconds"):
    w = w.queryName(name).option("checkpointLocation", path("_checkpoints/" + name))
    return (
        w.trigger(processingTime=interval)
        if continuous
        else w.trigger(availableNow=True)
    ).start()


def publish(df, name, key):
    df.select(
        F.col(key).cast("string").alias("key"), F.to_json(F.struct("*")).alias("value")
    ).write.format("kafka").option("kafka.bootstrap.servers", broker).option(
        "topic", topics[name]
    ).save()


def cli(fn):
    p = argparse.ArgumentParser()
    p.add_argument("--date", type=date.fromisoformat)
    p.add_argument("--continuous", action="store_true")
    p.add_argument("--files", action="store_true")
    a = p.parse_args()
    fn(get_spark(fn.__module__), a)
