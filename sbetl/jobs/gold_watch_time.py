from sbetl.core import F, W, cli, read, save


def run(s, a):
    d = read(s, "silver.viewing_sessions")
    if a.date:
        d = d.where(F.col("day") == a.date)
    daily = d.groupBy("day", "title_id", "title", "language").agg(
        F.sum("watched_sec").alias("seconds"),
        F.countDistinct("user_id").alias("viewers"),
    )
    save(daily, "gold.watch_time_daily", a.date)
    w = W.partitionBy("day", "language").orderBy(F.desc("seconds"), "title_id")
    save(
        daily.withColumn("rank", F.row_number().over(w)).filter("rank<=10"),
        "gold.top_titles",
        a.date,
    )
    p = (
        read(s, "silver.player_events")
        .filter("event_type in ('complete','heartbeat')")
        .withColumn("month", F.date_format("day", "yyyy-MM"))
    )
    if a.date:
        p = p.filter(F.col("month") == str(a.date)[:7])
    act = (
        p.groupBy("day", "month")
        .agg(F.countDistinct("user_id").alias("dau"))
        .join(p.groupBy("month").agg(F.countDistinct("user_id").alias("mau")), "month")
    )
    act = save(act, "gold.active_users", a.date)
    comp = (
        act.groupBy("month")
        .agg(
            F.round(F.avg("dau"), 1).alias("avg_daily_active_users"),
            F.max("mau").alias("monthly_active_users"),
        )
        .selectExpr(
            "month",
            "stack(2,'avg_daily_active_users',avg_daily_active_users,'monthly_active_users',double(monthly_active_users)) as (metric,actual)",
        )
        .join(read(s, "silver.published_metrics"), ["month", "metric"])
        .withColumn("change_pct", F.expr("round(100*(actual/value-1),2)"))
    )
    save(comp, "gold.restatement").show()
    save(
        read(s, "silver.player_events")
        .filter("event_type='start'")
        .join(read(s, "silver.episodes"), "content_id")
        .groupBy("title", "season", "episode_no")
        .agg(F.countDistinct("profile_id").alias("profiles")),
        "gold.episodes",
    )


if __name__ == "__main__":
    cli(run)
