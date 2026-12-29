"""Incremental previews. Nightly full-history datasets remain authoritative."""

from sbetl.core import (
    DeltaTable,
    F,
    cli,
    exists,
    merge,
    path,
    publish,
    read,
    save,
    start,
)
from sbetl.jobs.clean import parse, schemas
from sbetl.jobs.silver_player import correct, normalize
from sbetl.jobs.sessions import sessions
from sbetl.jobs.subscription_state import history
from sbetl.jobs.monitoring import track


def process(df, i):
    if df.isEmpty():
        return
    n = "player" if "event_id" in df.columns else "subscriptions"
    s = df.sparkSession
    columns = schemas[n].split()
    data = (
        df.select(*columns)
        .withColumn(
            "identity",
            F.to_json(F.struct(*columns)) if n != "player" else F.col("event_id"),
        )
        .dropDuplicates(["identity"])
    )
    all_rows = merge(data, "silver.live_" + n + "_events", "identity")
    if n == "player":
        affected = data.select("profile_id", "device_id", "content_id").distinct()
        changes = all_rows.join(
            affected, ["profile_id", "device_id", "content_id"], "left_semi"
        )
        corrected = correct(
            normalize(changes).join(
                read(s, "silver.clock_offsets"), "device_id", "left"
            )
        )
        # Rebuild affected groups, including sessions bridged by late arrivals.
        out = sessions(corrected)
        target = "silver.live_sessions"
        if not exists(target):
            save(out, target)
        else:
            old = read(s, target).join(
                affected, ["profile_id", "device_id", "content_id"], "left_semi"
            )
            ids = ["profile_id", "device_id", "content_id", "sid"]
            stale = old.join(out, ids, "left_anti").withColumn("remove", F.lit(True))
            src = out.withColumn("remove", F.lit(False)).unionByName(stale)
            mapping = {k: "b." + k for k in out.columns}
            (
                DeltaTable.forPath(s, path(target))
                .alias("a")
                .merge(src.alias("b"), " AND ".join(f"a.{k}=b.{k}" for k in ids))
                .whenMatchedDelete("b.remove")
                .whenMatchedUpdate(set=mapping)
                .whenNotMatchedInsert(condition="not b.remove", values=mapping)
                .execute()
            )
    else:
        current = (
            history(
                all_rows.join(data.select("user_id").distinct(), "user_id", "left_semi")
            )
            .where("valid_to is null")
            .drop("identity")
        )
        merge(current, "silver.current_plan", "user_id", True)
        publish(current, "subscription_state", "user_id")


def run(s, a):
    qs = []
    for n in ["subscriptions", "player"]:
        source = s.readStream.format("delta").load(path("bronze." + n))
        good = parse(source, n).where("reason is null")
        qs.append(
            start(good.writeStream.foreachBatch(process), "preview_" + n, a.continuous)
        )
    track(s, qs)


if __name__ == "__main__":
    cli(run)
