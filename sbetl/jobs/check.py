from sbetl.core import F, cli, os, read


def run(s, a):
    if os.getenv("FORCE_FAIL") == "1":
        raise RuntimeError("Failure drill")
    d = read(s, "gold.dq_metrics")
    if a.date:
        d = d.filter(F.col("day") == a.date)
    if d.where("severity='FAIL' and failures>0").take(1):
        raise RuntimeError("Check silver quarantine")
    if read(s, "gold.lag").where("lag<>0").take(1):
        raise RuntimeError("Kafka lag present")
    if read(s, "gold.revenue_reconciliation").filter("status='orphan'").take(1):
        raise RuntimeError("Orphan payment")


if __name__ == "__main__":
    cli(run)
