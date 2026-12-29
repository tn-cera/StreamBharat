from sbetl.core import F, W, cli, read, save


def cap(d):
    # A fixed final frame cannot accrue another five minutes.
    return d.withColumn(
        "seconds",
        F.expr("""case when event_type in ('heartbeat','complete')
 then least(300D,greatest(0D,position_sec-coalesce(prev_pos,0D))) else 0D end"""),
    )


def sessions(p):
    ids = ["profile_id", "device_id", "content_id"]
    w = W.partitionBy(*ids).orderBy("event_time", "event_id")
    d = (
        p.withColumn("prev", F.lag("event_time").over(w))
        .withColumn(
            "new_session",
            F.expr("if(prev is null or event_time>=prev+interval 30 minutes,1,0)"),
        )
        .withColumn("sid", F.sum("new_session").over(w))
        .withColumn(
            "prev_pos", F.when(F.col("new_session") == 0, F.lag("position_sec").over(w))
        )
    )
    return (
        cap(d)
        .groupBy(*ids, "sid", "user_id")
        .agg(
            F.min("event_time").alias("started"),
            F.max("event_time").alias("ended"),
            F.sum("seconds").cast("long").alias("watched_sec"),
            F.max(F.expr("int(event_type='complete')")).alias("finished"),
        )
        .withColumn("day", F.to_date("started"))
    )


def enrich(d, t):
    return (
        d.alias("p")
        .join(
            F.broadcast(t).alias("t"),
            F.expr(
                "p.content_id=t.content_id and p.day>=valid_from and (p.day<valid_to or valid_to is null)"
            ),
            "left",
        )
        .select(
            "p.*",
            "t.title_id",
            "t.title",
            "t.duration_sec",
            "t.language",
            "t.partner_id",
            "t.season",
            "t.episode_no",
            "t.age_rating",
        )
    )


def run(s, a):
    p = read(s, "silver.player_events")
    if a.date:
        p = p.filter(F.abs(F.datediff("day", F.lit(a.date))) <= 1)
    d = enrich(sessions(p), read(s, "silver.titles_history")).withColumn(
        "completion", F.expr("least(1D,watched_sec/duration_sec)")
    )
    save(d, "silver.viewing_sessions", a.date)


if __name__ == "__main__":
    cli(run)
