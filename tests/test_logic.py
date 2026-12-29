from sbetl.jobs.silver_player import correct, normalize
from sbetl.jobs.sessions import cap
from sbetl.jobs.subscription_state import history
from sbetl.jobs.gold_revenue import royalties
from sbetl.jobs.clean import parse


def test_position(spark):
    assert [
        r.position_sec
        for r in normalize(
            spark.sql(
                "select * from values ('7',null),(null,'7500') as t(position_sec,position_ms)"
            )
        ).collect()
    ] == [7, 7.5]


def test_time(spark):
    d = spark.sql(
        "select timestamp'2026-07-01 05:30:00' client_ts,19800 skew_sec,explode(array(null,'offline')) download_id"
    )
    assert [r[0] for r in correct(d).selectExpr("hour(event_time)").collect()] == [0, 5]


def test_session(spark):
    d = spark.sql(
        "select * from values ('seek',0,700),('heartbeat',700,1000),('heartbeat',1000,1000),('complete',1000,1020) t(event_type,prev_pos,position_sec)"
    )
    assert [r.seconds for r in cap(d).collect()] == [0, 300, 0, 20]


def test_recovery(spark):
    d = spark.sql(
        "select * from values ('a','renew',timestamp'2026-07-08'),('a','payment_failed',timestamp'2026-07-01') t(user_id,event_type,event_ts)"
    )
    r = history(d).orderBy("event_ts").collect()
    assert r[0].recovered and r[1].status == "active" and r[1].valid_to is None


def test_split(spark):
    d = spark.sql(
        "select 1000 revenue,1 seconds,4 total_seconds,40 revenue_share_pct,150 minimum_guarantee_inr_per_quarter"
    )
    r = royalties(d).first()
    assert r.earned == 100 and r.payout == 150


def test_dead_letter(spark):
    d = spark.sql("select 'x' topic,1 partition,1 offset,'ERR|reset' value")
    assert parse(d, "player").first().reason == "not_json"
