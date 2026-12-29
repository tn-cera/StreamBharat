from sbetl.core import F, cli, merge, raw
from sbetl.jobs.clean import schemas


def run(s, a):
    files = sorted(
        str(f)
        for f in (raw / "player").glob("playback*.json")
        if (a.files or f.stem < "playback_2026-10-01")
        and (not a.date or str(a.date) in f.name)
    )
    if not files:
        if a.date:
            return
        raise ValueError("No history. Generate data first.")
    df = (
        s.read.schema(
            ",".join(
                k + (" timestamp" if k.endswith("_ts") else " string")
                for k in schemas["player"].split()
            )
        )
        .json(files)
        .withColumn("source", F.lit("file"))
        .withColumn("origin", F.regexp_extract(F.input_file_name(), "([^/]+)$", 1))
        .dropDuplicates(["event_id"])
    )
    merge(df, "silver.history", "event_id")


if __name__ == "__main__":
    cli(run)
