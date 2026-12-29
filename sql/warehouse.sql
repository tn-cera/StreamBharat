CREATE INDEX IF NOT EXISTS watch_day ON watch_time_daily(day,language);
CREATE INDEX IF NOT EXISTS billing_day ON revenue_reconciliation(day,status);
CREATE OR REPLACE VIEW weekly_titles AS
WITH s AS (SELECT language,title_id,title,sum(seconds) AS seconds FROM watch_time_daily
WHERE day >= (SELECT max(day)-6 FROM watch_time_daily WHERE day BETWEEN '2026-07-01' AND '2026-10-31')
AND day<='2026-10-31' GROUP BY 1,2,3)
SELECT * FROM (SELECT s.*, row_number() over(partition by language order by seconds desc,title_id) AS pos FROM s) z WHERE pos<=10;
CREATE OR REPLACE VIEW pacing AS
SELECT day,campaign_id,advertiser,spend,plan,spend-plan AS variance,
CASE WHEN spend>plan THEN 'ahead' ELSE 'behind' END AS pace FROM campaign_daily;
