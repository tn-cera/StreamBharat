from sbetl.core import F, W, cli, read, save


def reconcile(charges, payments):
    cols = ["user_id", "gateway", "event_type", "amount"]
    x = charges.where("price>0").selectExpr(
        "user_id", "gateway", "event_type", "decimal(price) amount", "event_ts"
    )
    y = payments.selectExpr(
        "user_id", "gateway", "event_type", "decimal(amount_inr) amount", "settled_ts"
    )
    j = (
        x.alias("x")
        .join(
            y.alias("y"),
            F.expr(
                " and ".join("x." + k + "=y." + k for k in cols)
                + " and y.settled_ts between x.event_ts and x.event_ts+interval 5 days"
            ),
            "full",
        )
        .selectExpr(
            *[f"coalesce(x.{k},y.{k}) {k}" for k in cols], "event_ts", "settled_ts"
        )
    )
    # Assign each settlement to the nearest preceding compatible charge.
    w = W.partitionBy(*cols, "settled_ts").orderBy(F.desc("event_ts"))
    matches = (
        j.filter("settled_ts is not null")
        .withColumn("rn", F.row_number().over(w))
        .filter("rn=1")
        .groupBy(*cols, "event_ts")
        .agg(
            F.count("*").alias("settlements"),
            F.min("settled_ts").alias("first_payment"),
        )
    )
    return (
        x.join(matches, cols + ["event_ts"], "full")
        .fillna({"settlements": 0})
        .withColumn("day", F.to_date(F.coalesce("event_ts", "first_payment")))
        .withColumn(
            "status",
            F.expr(
                "case when event_ts is null then 'orphan' when settlements=0 then 'unsettled' when settlements>1 then 'double' else 'matched' end"
            ),
        )
    )


def royalties(d):
    return d.withColumn(
        "earned",
        F.expr(
            "cast(revenue*seconds/total_seconds*revenue_share_pct/100 as decimal(20,2))"
        ),
    ).withColumn("payout", F.greatest("earned", "minimum_guarantee_inr_per_quarter"))


def run(s, a):
    r = save(
        reconcile(
            read(s, "silver.raw_subscriptions"), read(s, "silver.raw_settlements")
        ),
        "gold.revenue_reconciliation",
        a.date,
    )
    q = F.expr("to_date(date_trunc('quarter',day))").alias("quarter")
    revenue = (
        r.filter("status in ('matched','double')")
        .groupBy(q)
        .agg(F.sum("amount").alias("revenue"))
    )
    views = (
        read(s, "silver.viewing_sessions")
        .groupBy(q, "partner_id")
        .agg(F.sum("watched_sec").alias("seconds"))
        .withColumn("total_seconds", F.sum("seconds").over(W.partitionBy("quarter")))
    )
    df = views.join(revenue, "quarter").join(
        read(s, "silver.content_partners"), "partner_id"
    )
    save(royalties(df), "gold.royalties")


if __name__ == "__main__":
    cli(run)
