from sbetl.core import F, cli, merge, read, save


def normalize(d):
    return d.withColumn(
        "position_sec",
        F.coalesce(
            F.col("position_ms").cast("double") / 1000,
            F.col("position_sec").cast("double"),
        ),
    ).drop("position_ms")


def correct(d):
    return d.withColumn(
        "event_time",
        F.expr(
            "case when download_id is null and abs(skew_sec)>600 then timestamp_seconds(unix_seconds(client_ts)-skew_sec) else client_ts end"
        ),
    ).withColumn("day", F.to_date("event_time"))


def run(s, a):
    d = read(s, "silver.history")
    if not a.files:
        k = (
            read(s, "silver.raw_player")
            .withColumn("origin", F.concat_ws(":", "topic", "partition", "offset"))
            .drop("topic", "partition", "offset")
            .withColumn("source", F.lit("Kafka"))
        )
        d = d.unionByName(k)
    d = normalize(d).dropDuplicates(["event_id"]).persist()
    offsets = (
        d.filter("download_id is null")
        .groupBy("device_id")
        .agg(
            F.expr(
                "percentile_approx(unix_seconds(client_ts)-unix_seconds(server_ts),0.5)"
            ).alias("skew_sec")
        )
        .filter("abs(skew_sec)>600 and (abs(skew_sec)<86400 or abs(skew_sec)>30000000)")
    )
    skew = save(offsets, "silver.clock_offsets")
    df = correct(d.join(F.broadcast(skew), "device_id", "left"))
    p = merge(df, "silver.player_events", "event_id", True)
    d.unpersist()
    save(
        p.groupBy("day", F.to_date("server_ts").alias("arrival"), "source").count(),
        "gold.recon_player_daily",
        a.date,
    )


if __name__ == "__main__":
    cli(run)
