from sbetl.core import F, W, cli, merge, publish, read, start, stream
from sbetl.jobs.monitoring import track


def rank(s):
    d = read(s, "gold.trend_windows")
    totals = W.partitionBy("start", "language")
    w = W.partitionBy("language", "content_id").orderBy("start").rowsBetween(-10, -1)
    d = (
        d.withColumn("share", F.col("starts") / F.sum("starts").over(totals))
        .withColumn("baseline", F.avg("share").over(w))
        .withColumn(
            "surge",
            F.expr("starts>=20 and share>greatest(0.05,coalesce(baseline,0)*2)"),
        )
    )
    return d.withColumn(
        "rank", F.row_number().over(totals.orderBy(F.desc("starts"), "content_id"))
    ).filter("rank<=10")


def update(df, i):
    if df.isEmpty():
        return
    s = df.sparkSession
    changes = df.selectExpr(
        "window.start start", "window.end end", "language", "content_id", "count starts"
    )
    merge(changes, "gold.trend_windows", "language content_id start", True)
    r = (
        rank(s)
        .join(changes.select("start", "language").distinct(), ["start", "language"])
        .withColumn("detected_at", F.current_timestamp())
        .withColumn("id", F.concat_ws("|", "start", "language", "rank"))
    )
    merge(r, "gold.trending", "id", True)
    publish(r, "trending", "id")


def run(s, a):
    d = (
        stream(s, "live_plays")
        .select(
            F.from_json(
                F.col("value").cast("string"),
                "event_id string,language string,content_id string,event_ts timestamp",
            ).alias("p")
        )
        .select("p.*")
        .withWatermark("event_ts", "13 minutes")
    )
    agg = d.groupBy(
        F.window("event_ts", "5 minutes", "30 seconds"), "language", "content_id"
    ).count()
    track(
        s,
        [
            start(
                agg.writeStream.outputMode("update").foreachBatch(update),
                "trending",
                a.continuous,
            )
        ],
    )


if __name__ == "__main__":
    cli(run)
