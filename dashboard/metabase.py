"""Provision a local Metabase 0.50 dashboard after first-time account setup."""

import json, os, urllib.request, getpass

base = os.getenv("MB_URL", "http://localhost:3000")
headers = {"Content-Type": "application/json"}


def api(path, data=None, method=None):
    req = urllib.request.Request(
        base + "/api/" + path,
        data=None if data is None else json.dumps(data).encode(),
        headers=headers,
        method=method,
    )
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def main():
    headers["X-Metabase-Session"] = api(
        "session", {"username": input("Metabase email "), "password": getpass.getpass()}
    )["id"]
    db = next((d for d in api("database")["data"] if d["name"] == "StreamBharat"), None)
    if not db:
        db = api(
            "database",
            dict(
                name="StreamBharat",
                engine="postgres",
                details=dict(
                    host="postgres",
                    port=5432,
                    dbname="ottdw",
                    user="ott",
                    password=os.getenv("PG_PASSWORD", "ott"),
                    ssl=False,
                ),
            ),
        )
    name = "StreamBharat | Board"
    board = next((d for d in api("dashboard") if d["name"] == name), None) or api(
        "dashboard", {"name": name}
    )
    cards = []
    existing = {c["name"]: c for c in api("card")}
    for i, (label, chart, sql) in enumerate(
        [
            (
                "Watch hours",
                "line",
                "select day,sum(seconds)/3600.0 hours from watch_time_daily where day between '2026-07-01' and '2026-10-31' group by day order by day",
            ),
            (
                "Daily users",
                "line",
                "select day,dau from active_users where day between '2026-07-01' and '2026-10-31' order by day",
            ),
            (
                "Over cap",
                "bar",
                "select advertiser,sum(breaches) excess from campaign_daily group by 1 order by 2 desc",
            ),
            (
                "Charge status",
                "bar",
                "select status,count(*) charges from revenue_reconciliation group by 1",
            ),
            (
                "Quality",
                "table",
                "select rule,sum(failures) hits from dq_metrics group by 1",
            ),
            ("Source lag", "table", "select topic,sum(lag) lag from lag group by 1"),
        ]
    ):
        title = "StreamBharat | " + label
        card = existing.get(title) or api(
            "card",
            dict(
                name=title,
                display=chart,
                visualization_settings={},
                dataset_query=dict(
                    type="native", database=db["id"], native=dict(query=sql)
                ),
            ),
        )
        cards.append(
            dict(
                id=-i - 1,
                card_id=card["id"],
                row=i // 2 * 5,
                col=i % 2 * 9,
                size_x=9,
                size_y=5,
                parameter_mappings=[],
                visualization_settings={},
            )
        )
    api("dashboard/" + str(board["id"]), {"dashcards": cards}, "PUT")
    print(base + "/dashboard/" + str(board["id"]))


if __name__ == "__main__":
    main()
