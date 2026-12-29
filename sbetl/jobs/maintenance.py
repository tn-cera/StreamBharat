from sbetl.core import DeltaTable, cli, path, topics


def run(s, a):
    for t in ["bronze." + n for n in list(topics)[:7]] + ["silver.player_events"]:
        d = DeltaTable.forPath(s, path(t))
        before = d.detail().first().numFiles
        if t.startswith("bronze"):
            d.optimize().executeCompaction()
        else:
            d.optimize().executeZOrderBy("day", "device_id")
        print(t, before, d.detail().first().numFiles)


if __name__ == "__main__":
    cli(run)
