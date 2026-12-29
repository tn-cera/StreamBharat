import yaml
from sbetl.core import F, Path, cli, read, save
from sbetl.jobs.sessions import enrich


def run(s, a):
    rules = yaml.safe_load(Path("conf/rules.yaml").read_text())

    def get(n):
        return F.broadcast(read(s, "silver." + n))

    p = (
        enrich(read(s, "silver.player_events"), get("titles_history"))
        .join(get("profiles"), ["profile_id", "user_id"], "left")
        .join(get("city_state").withColumnRenamed("city", "ip_city"), "ip_city", "left")
        .join(
            get("licences").selectExpr(
                "content_id title_id", "region state", "licence_end"
            ),
            ["title_id", "state"],
            "left",
        )
    )
    p = p.join(
        get("titles_history").selectExpr("content_id", "1 known_id").distinct(),
        "content_id",
        "left",
    )
    b = (
        read(s, "silver.raw_subscriptions")
        .join(get("plans"), "plan", "left")
        .withColumn("day", F.to_date("event_ts"))
    )
    result = None
    for name, d in [("player", p), ("billing", b)]:
        if a.date:
            d = d.filter(F.col("day") == a.date)
        rr = [r for r in rules if r["table"] == name]
        flags = [
            F.struct(
                F.lit(r["name"]).alias("rule"),
                F.lit(r["severity"]).alias("severity"),
                F.coalesce(F.expr(r["condition"]), F.lit(False)).alias("failed"),
            )
            for r in rr
        ]
        checked = d.withColumn("checks", F.array(*flags)).persist()
        save(
            checked.withColumn(
                "violations", F.expr("transform(filter(checks,x->x.failed),x->x.rule)")
            )
            .filter("size(violations)>0")
            .drop("checks"),
            "silver.quarantine_" + name,
            a.date,
        )
        m = (
            checked.select("day", F.explode("checks").alias("c"))
            .groupBy("day", "c.rule", "c.severity")
            .agg(
                F.count("*").alias("tested"),
                F.expr("count_if(c.failed)").alias("failures"),
            )
        )
        result = m if result is None else result.union(m)
    save(result, "gold.dq_metrics", a.date)
    s.catalog.clearCache()


if __name__ == "__main__":
    cli(run)
