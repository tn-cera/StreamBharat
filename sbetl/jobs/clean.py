from sbetl.core import F, cli, exists, merge, publish, read, save

# Strings preserve gateway representations until validation.
schemas = {
    "player": "event_id user_id profile_id device_id content_id event_type position_sec position_ms network client_ts server_ts ip_city device_type app_version download_id",
    "subscriptions": "user_id event_type plan price event_ts gateway",
    "settlements": "gateway user_id amount_inr settled_ts event_type",
    "search": "search_id profile_id query_text results_count clicked_content_id ts",
    "ratings": "profile_id content_id rating ts",
    "ad_breaks": "break_id user_id profile_id content_id break_ts filled impression_id",
    "impressions": "impression_id user_id profile_id content_id campaign_id ad_break_ts duration_sec completed cpm_inr",
}
keys = [
    "event_id user_id profile_id",
    "user_id",
    "user_id",
    "search_id profile_id",
    "profile_id",
    "user_id break_id",
    "user_id campaign_id impression_id",
]


def parse(df, n):
    schema = ",".join(x + " string" for x in schemas[n].split() + ["_corrupt_record"])
    d = df.withColumn("obj", F.from_json("value", schema)).select(
        "topic", "partition", "offset", "value", "obj.*"
    )
    why = F.when(
        F.col("_corrupt_record").isNotNull(),
        F.when(F.col("value").startswith("ERR|"), "not_json").otherwise("truncated"),
    )
    for k in keys[list(schemas).index(n)].split():
        why = why.when(F.coalesce(F.col(k), F.lit("")) == "", "missing_key")
    for k in schemas[n].split():
        if k.endswith("_ts") or k == "ts":
            d = d.withColumn(k, F.to_timestamp(k))
            why = why.when(F.col(k).isNull(), "bad_timestamp")
        if k in ("amount_inr", "price", "cpm_inr"):
            why = why.when(
                ~F.coalesce(F.col(k).rlike(r"^[0-9]+$"), F.lit(False)), "bad_amount"
            )
    return d.withColumn("reason", why).drop("_corrupt_record")


def run(s, a):
    bad = None
    for n in schemas:
        d = parse(read(s, "bronze." + n), n)
        b = d.filter("reason is not null").select(
            "topic", "partition", "offset", "value", "reason"
        )
        bad = b if bad is None else bad.union(b)
        clean = d.filter("reason is null").drop("reason", "value")
        if n != "player":
            clean = clean.dropDuplicates(schemas[n].split())
        save(clean, "silver.raw_" + n)
    if exists("bronze.dlq"):
        bad = bad.join(
            read(s, "bronze.dlq"), ["topic", "partition", "offset"], "left_anti"
        )
    bad = bad.withColumn(
        "message_id", F.concat_ws(":", "topic", "partition", "offset")
    ).persist()
    if not bad.isEmpty():
        publish(bad, "dlq", "message_id")
        merge(bad, "bronze.dlq", "message_id")
    bad.unpersist()
    if exists("bronze.dlq"):
        read(s, "bronze.dlq").groupBy("topic", "reason").count().show(50, False)


if __name__ == "__main__":
    cli(run)
