from sbetl.core import F, cli, exists, merge, publish, read, start, stream
from sbetl.jobs.monitoring import track


def alerts(d, c):
    d = d.join(c, "campaign_id")
    cap = d.where("impressions>daily_frequency_cap").selectExpr(
        "day",
        "campaign_id",
        "user_id",
        "'frequency' reason",
        "double(impressions) actual",
        "double(daily_frequency_cap) threshold",
    )
    pace = (
        d.groupBy("day", "campaign_id")
        .agg(
            F.sum("spend").alias("actual"),
            F.expr("max(budget_inr/(datediff(end_date,start_date)+1))").alias("budget"),
            F.max("latest").alias("latest"),
        )
        .withColumn(
            "threshold",
            F.expr(
                "budget*greatest(60,unix_seconds(latest)-unix_seconds(timestamp(day)))/86400"
            ),
        )
        .where("actual>threshold")
        .selectExpr(
            "day",
            "campaign_id",
            "'*' user_id",
            "'pacing' reason",
            "actual",
            "threshold",
        )
    )
    return cap.union(pace).withColumn(
        "id", F.concat_ws("|", "day", "campaign_id", "user_id", "reason")
    )


def update(df, i):
    if df.isEmpty():
        return
    s = df.sparkSession
    d = merge(df, "silver.live_spend", "day campaign_id user_id", True)
    new = alerts(d, read(s, "silver.ad_campaigns"))
    if exists("gold.alerts"):
        new = new.join(read(s, "gold.alerts"), "id", "left_anti")
    new = new.persist()
    if not new.isEmpty():
        publish(new, "ad_pacing", "id")
        merge(new, "gold.alerts", "id")
    new.unpersist()


def run(s, a):
    d = (
        stream(s, "live_ads")
        .select(
            F.from_json(
                F.col("value").cast("string"),
                "user_id string,campaign_id string,cpm_inr double,ad_break_ts timestamp",
            ).alias("p")
        )
        .select("p.*")
        .withWatermark("ad_break_ts", "15 minutes")
    )
    agg = (
        d.groupBy(
            F.window("ad_break_ts", "1 day", "1 day", "18 hours 30 minutes"),
            "campaign_id",
            "user_id",
        )
        .agg(
            F.count("*").alias("impressions"),
            (F.sum("cpm_inr") / 1000).alias("spend"),
            F.max("ad_break_ts").alias("latest"),
        )
        .selectExpr(
            "to_date(window.start) day",
            "campaign_id",
            "user_id",
            "impressions",
            "spend",
            "latest",
        )
    )
    track(
        s,
        [
            start(
                agg.writeStream.outputMode("update").foreachBatch(update),
                "ad_pacing",
                a.continuous,
            )
        ],
    )


if __name__ == "__main__":
    cli(run)
