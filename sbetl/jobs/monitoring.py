import time, json
from confluent_kafka import Consumer, TopicPartition
from sbetl.core import DeltaTable, broker, cli, lake, path, save, topics


def track(s, qs):
    seen = set()
    while True:
        active = any(q.isActive for q in qs)
        rows = []
        for q in qs:
            if q.exception():
                raise q.exception()
            for p in q.recentProgress:
                key = q.name, p["batchId"], p["timestamp"]
                if key in seen:
                    continue
                seen.add(key)
                rows.append(
                    (
                        *key,
                        float(p["inputRowsPerSecond"]),
                        float(p["processedRowsPerSecond"]),
                        int(p.get("durationMs", {}).get("triggerExecution", 0)),
                        p.get("eventTime", {}).get("max"),
                    )
                )
        if rows:
            s.createDataFrame(
                rows,
                "query string,batch long,observed string,input_rps double,processed_rps double,duration_ms long,event_max string",
            ).coalesce(1).write.format("delta").mode("append").save(
                path("gold.stream_metrics")
            )
        if not active:
            break
        time.sleep(4)
    if qs[0].name.startswith("bronze"):
        run(s, None)


def run(s, a):
    c = Consumer(
        {
            "bootstrap.servers": broker,
            "broker.address.family": "v4",
            "group.id": "sb-audit",
            "enable.auto.commit": False,
        }
    )
    rows = []
    for n, t in list(topics.items())[:7]:
        d = lake / "_checkpoints" / ("bronze_" + n)
        files = [int(x.name) for x in (d / "commits").glob("*") if x.name.isdigit()]
        if not files:
            continue
        offsets = json.loads(
            (d / "offsets" / str(max(files))).read_text().splitlines()[-1]
        )[t]
        for k, v in offsets.items():
            lo, hi = c.get_watermark_offsets(TopicPartition(t, int(k)), timeout=10)
            rows.append((t, int(k), lo, hi, v, hi - v))
    c.close()
    if rows:
        save(
            s.createDataFrame(
                rows,
                "topic string,partition int,earliest long,latest long,processed long,lag long",
            ),
            "gold.lag",
        ).show(30, False)
    fresh = [
        (x.name, DeltaTable.forPath(s, str(x)).history(1).first().timestamp)
        for x in (lake / "gold").iterdir()
        if (x / "_delta_log").exists() and x.name != "freshness"
    ]
    if fresh:
        save(s.createDataFrame(fresh, ["dataset", "last_write"]), "gold.freshness")


if __name__ == "__main__":
    cli(run)
