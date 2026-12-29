from sbetl.core import F, W, cli, publish, read, save


def history(d):
    w = W.partitionBy("user_id").orderBy("event_ts", "event_type")
    return (
        d.withColumn("valid_from", F.col("event_ts"))
        .withColumn("valid_to", F.lead("event_ts").over(w))
        .withColumn(
            "status",
            F.expr(
                "case event_type when 'payment_failed' then 'grace' when 'cancel' then 'cancelled' when 'pause' then 'paused' when 'trial_start' then 'trial' else 'active' end"
            ),
        )
        .withColumn("previous", F.lag("event_type").over(w))
        .withColumn("next_event", F.lead("event_type").over(w))
        .withColumn(
            "recovered",
            F.expr(
                "event_type='payment_failed' and next_event='renew' and valid_to<=valid_from+interval 7 days"
            ),
        )
        .withColumn(
            "churn",
            F.expr(
                "case when event_type='cancel' then if(previous='payment_failed','involuntary','voluntary') end"
            ),
        )
    )


def run(s, a):
    d = history(read(s, "silver.raw_subscriptions"))
    t = save(d, "silver.subscriptions")
    save(t.filter("churn is not null").groupBy("churn").count(), "gold.churn")
    if not a.files:
        publish(t.filter("valid_to is null"), "subscription_state", "user_id")


if __name__ == "__main__":
    cli(run)
