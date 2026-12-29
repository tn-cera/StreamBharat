from sbetl.core import F, cli, read, topics


def run(s, a):
    lag = read(s, "gold.lag")
    for n in list(topics)[:7]:
        rows = read(s, "bronze." + n)
        offsets = rows.groupBy("topic", "partition").agg(
            F.count("*").alias("rows"),
            F.countDistinct("offset").alias("unique_offsets"),
            F.min("offset").alias("first"),
            F.max("offset").alias("last"),
        )
        result = (
            lag.filter(F.col("topic") == topics[n])
            .join(offsets, ["topic", "partition"], "left")
            .fillna({"rows": 0, "unique_offsets": 0})
        )
        result.show(30, False)
        if result.filter(
            "lag<>0 OR rows<>unique_offsets OR rows<>processed-earliest"
        ).take(1):
            raise RuntimeError(n)
        if (
            rows.groupBy("key")
            .agg(F.countDistinct("partition").alias("n"))
            .where("n>1")
            .take(1)
        ):
            raise RuntimeError("Key moved between partitions")
    for t, sql in [
        ("silver.player_events", "count(distinct event_id)"),
        ("gold.watch_time_daily", "sum(seconds)"),
        ("silver.raw_impressions", "count(*)"),
        (
            "gold.revenue_reconciliation",
            "sum(if(status in ('matched','double'),amount,0))",
        ),
    ]:
        print(t, read(s, t).selectExpr(sql).first()[0])


if __name__ == "__main__":
    cli(run)
