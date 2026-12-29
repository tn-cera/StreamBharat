from sbetl.core import cli, path, start, stream, topics


def run(s, a):
    qs = []
    for n in list(topics)[:7]:
        df = stream(s, n).selectExpr(
            "topic",
            "partition",
            "offset",
            "timestamp",
            "cast(key as string) key",
            "headers",
            "cast(value as string) value",
            "current_timestamp() ingested_at",
            "current_date() ingest_date",
        )
        w = (
            df.writeStream.format("delta")
            .partitionBy("ingest_date")
            .option("path", path("bronze." + n))
        )
        qs.append(start(w, "bronze_" + n, a.continuous))
    from sbetl.jobs.monitoring import track

    track(s, qs)


if __name__ == "__main__":
    cli(run)
