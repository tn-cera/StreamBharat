from sbetl.core import F, W, cli, path, read, save, start, stream


def match(b, i):
    return (
        b.alias("b")
        .join(
            i.alias("i"),
            F.expr(
                """b.impression_id=i.impression_id and i.ad_break_ts between b.break_ts - interval 1 minute and b.break_ts + interval 35 minutes"""
            ),
            "full",
        )
        .selectExpr(
            "b.break_id",
            "i.impression_id",
            "coalesce(b.user_id,i.user_id) user_id",
            "coalesce(i.content_id,b.content_id) content_id",
            "i.campaign_id",
            "coalesce(b.break_ts,i.ad_break_ts) stamp",
            "double(i.cpm_inr)/1000 spend",
        )
        .withColumn("day", F.to_date("stamp"))
    )


def live(s):
    from sbetl.jobs.clean import schemas

    def feed(n, time):
        schema = ",".join(
            x + (" timestamp" if x == time else " string") for x in schemas[n].split()
        )
        return (
            stream(s, n)
            .select(F.from_json(F.col("value").cast("string"), schema).alias("r"))
            .select("r.*")
            .where(F.col(time).isNotNull())
            .withWatermark(time, "40 minutes")
            .dropDuplicatesWithinWatermark(
                ["break_id" if n == "ad_breaks" else "impression_id"]
            )
        )

    return start(
        match(feed("ad_breaks", "break_ts"), feed("impressions", "ad_break_ts"))
        .writeStream.format("delta")
        .option("path", path("silver.live_delivery")),
        "delivery",
        True,
    )


def run(s, a):
    if a.continuous:
        from sbetl.jobs.monitoring import track

        return track(s, [live(s)])
    t = (
        read(s, "silver.titles_history")
        .filter("valid_to is null")
        .select("content_id", "genres")
    )
    c = read(s, "silver.ad_campaigns").drop("cpm_inr")
    d = (
        match(read(s, "silver.raw_ad_breaks"), read(s, "silver.raw_impressions"))
        .join(t, "content_id", "left")
        .join(c, "campaign_id", "left")
    )
    w = W.partitionBy("day", "user_id", "campaign_id").orderBy("stamp", "impression_id")
    d = d.withColumn(
        "excess", F.row_number().over(w) > F.col("daily_frequency_cap")
    ).withColumn(
        "off_target",
        F.expr(
            "target_genres!='ALL' and not arrays_overlap(genres,split(target_genres,'[|]'))"
        ),
    )
    d = save(d, "silver.ad_delivery", a.date)
    save(
        d.groupBy("day", F.hour("stamp").alias("hour")).agg(
            F.count("break_id").alias("breaks"),
            F.count("impression_id").alias("impressions"),
            F.expr("count_if(break_id is null)").alias("orphans"),
            F.expr("count_if(impression_id is null)").alias("unfilled"),
        ),
        "gold.ad_delivery",
        a.date,
    )
    save(
        d.filter("impression_id is not null")
        .groupBy("day", "campaign_id", "advertiser")
        .agg(
            F.count("*").alias("impressions"),
            F.sum("spend").alias("spend"),
            F.expr("count_if(excess)").alias("breaches"),
            F.expr("count_if(off_target)").alias("off_target"),
            F.expr("max(budget_inr/(1+datediff(end_date,start_date)))").alias("plan"),
        ),
        "gold.campaign_daily",
        a.date,
    )


if __name__ == "__main__":
    cli(run)
