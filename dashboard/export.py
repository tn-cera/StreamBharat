import json
from datetime import datetime, timezone
from pathlib import Path


QUERIES = dict(
    daily="""select day,sum(seconds)/3600.0,dau,mau,breaks,filled,charges,amount,unsettled,doubles,issues
 from watch_time_daily join active_users using(day)
 left join (select day,sum(breaks) breaks,sum(breaks-unfilled) filled from ad_delivery group by day) a using(day)
 left join (select day,count(*) charges,sum(amount) filter(where status in ('matched','double')) amount,count(*) filter(where status='unsettled') unsettled,count(*) filter(where status='double') doubles from revenue_reconciliation group by day) b using(day)
 left join (select day,sum(failures) issues from dq_metrics group by day) q using(day)
 where day between '2026-07-01' and '2026-10-31' group by 1,3,4,5,6,7,8,9,10,11 order by day""",
    titles="select to_char(day,'MM'),title,language,sum(seconds)/3600.0 from watch_time_daily where day between '2026-07-01' and '2026-10-31' and title is not null group by 1,2,3 order by 2",
    ads="select to_char(day,'MM'),advertiser,sum(impressions),sum(breaches),sum(off_target),sum(spend) from campaign_daily group by 1,2",
    rules="select to_char(day,'MM'),rule,sum(failures),sum(tested) from dq_metrics where day between '2026-07-01' and '2026-10-31' group by 1,2",
    episodes="select episode_no,profiles from episodes where title='Dharavi Nights' and season=1 order by 1",
    partners="select quarter,name,earned,payout from royalties order by 1,4 desc",
    published="select right(month,2),value,actual,change_pct from restatement where metric='avg_daily_active_users' order by 1",
    lag="select topic,sum(processed),sum(lag) from lag group by 1 order by 2 desc",
    rates="select query,round(max(input_rps)::numeric,1),round(max(processed_rps)::numeric,1),max(duration_ms) from stream_metrics group by 1 order by 1",
    fresh="select dataset,last_write+interval '330 minutes' from freshness order by 1",
)


def snapshot(connect):
    queries = QUERIES.copy()
    with connect() as db, db.cursor() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        data = {"asof": datetime.now(timezone.utc).isoformat()}
        c.execute("select to_regclass('trending'),to_regclass('alerts')")
        trends, alerts = c.fetchone()
        if trends:
            queries["leaders"] = (
                'select r.language,coalesce(t.title,r.content_id),r.starts,round(100*r.share::numeric,1) from trending r left join (select title_id,max(title) title from watch_time_daily group by 1) t on r.content_id=t.title_id where rank=1 and "start"=(select max("start") from trending where "end"<=detected_at) order by 3 desc'
            )
        if alerts:
            queries["warnings"] = (
                "select campaign_id,reason,count(*) from alerts group by 1,2 order by 3 desc"
            )
        for n, q in queries.items():
            c.execute(q)
            data[n] = c.fetchall()
    data = json.dumps(
        data,
        default=lambda v: (
            float(v)
            if hasattr(v, "as_tuple") and not isinstance(v, datetime)
            else str(v)
        ),
        ensure_ascii=False,
        separators=(",", ":"),
    ).replace("<", "\\u003c")
    return data


def export():
    from sbetl.jobs.serve_postgres import connect
    data = snapshot(connect)
    root = Path(__file__).parent
    (root / "StreamBharat.html").write_text(
        (root / "template.html").read_text(encoding="utf8").replace("__DATA__", data),
        encoding="utf8",
    )


if __name__ == "__main__":
    export()
