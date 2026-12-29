import json, csv
from sbetl.core import F, W, cli, date, raw, read, save

refs = {
    "content/licences": "content_id string, region string, licence_start date, licence_end date",
    "ads/ad_campaigns": "campaign_id string, advertiser string, budget_inr int,start_date date,end_date date,daily_frequency_cap int,target_genres string,cpm_inr int",
    "reference/content_partners": "partner_id string,name string,revenue_share_pct double,minimum_guarantee_inr_per_quarter long",
    "reference/city_state": "city string,state string",
    "reference/plans": "plan string,price_inr_per_month int,max_screens int",
    "reference/genre_mapping": "raw_genre string,standard_genre string",
    "reference/cdn_edges": "edge string,pop_code string,region string",
    "reference/cdn_rates": "cdn string,region string,rate_inr_per_gb double",
    "reference/published_metrics": "month string,metric string,value double,published_ts timestamp",
}


def catalog(s):
    with open(raw / "reference/genre_mapping.csv") as f:
        genre = {r["raw_genre"]: r["standard_genre"] for r in csv.DictReader(f)}
    rows = []
    for f in sorted((raw / "content").glob("catalog*.json")):
        snap = date.fromisoformat(f.stem[8:])
        for t in json.loads(f.read_text()):

            def row(e, season=None):
                rows.append(
                    (
                        e["content_id"],
                        t["content_id"],
                        t["title"],
                        t["type"],
                        e.get("duration_sec"),
                        season,
                        e.get("episode_no"),
                        t["languages"][0],
                        [genre.get(g, g) for g in t["genres"]],
                        t["age_rating"],
                        t["tier"],
                        t["partner_id"],
                        date.fromisoformat(e["release_date"]),
                        snap,
                    )
                )

            row(t)
            for season in t.get("seasons", []):
                for e in season["episodes"]:
                    row(e, season["season"])
    d = s.createDataFrame(
        rows,
        "content_id string,title_id string,title string,kind string,duration_sec int,season int,episode_no int,language string,genres array<string>,age_rating string,tier string,partner_id string,released date,valid_from date",
    )
    w = W.partitionBy("content_id").orderBy("valid_from")
    return d.withColumn("valid_to", F.lead("valid_from").over(w)).withColumn(
        "valid_from",
        F.when(
            F.row_number().over(w) == 1, F.least("released", "valid_from")
        ).otherwise(F.col("valid_from")),
    )


def cdn(s):
    edges = F.broadcast(read(s, "silver.cdn_edges"))
    a = s.read.text(str(raw / "cdn/*.log"))
    pat = r'^(\S+) (\S+) (\S+) "GET /v/([^/]+)/\S+ HTTP/2" (\d+) (\d+) "([^"]+)"$'
    b = s.read.text(str(raw / "cdn/*.tsv"))
    p = F.split("value", "\t")
    save(
        a.filter(~F.col("value").rlike(pat)).union(b.filter(F.size(p) != 7)),
        "silver.cdn_rejects",
    )
    cols = ["requested", "edge", "client", "content_id", "status", "bytes", "agent"]
    a = (
        a.filter(F.col("value").rlike(pat))
        .select(
            *[
                F.regexp_extract("value", pat, i + 1).alias(k)
                for i, k in enumerate(cols)
            ]
        )
        .join(edges, "edge")
        .withColumn("requested", F.to_timestamp("requested"))
        .withColumn("provider", F.lit("AkashCDN"))
    )
    b = (
        b.filter(F.size(p) == 7)
        .select(*[p[i].alias(k if i != 1 else "pop_code") for i, k in enumerate(cols)])
        .join(edges, "pop_code")
        .withColumn("requested", F.timestamp_seconds(F.col("requested").cast("long")))
        .withColumn("content_id", F.split("content_id", "/")[1])
        .withColumn("provider", F.lit("NimbusEdge"))
    )
    save(
        a.unionByName(b)
        .withColumn("bytes", F.col("bytes").cast("long"))
        .withColumn("status", F.col("status").cast("int")),
        "silver.cdn_requests",
    )


def run(s, a):
    t = save(catalog(s), "silver.titles_history")
    save(t.filter("season is not null and valid_to is null"), "silver.episodes")
    for file, schema in refs.items():
        save(
            s.read.schema(schema)
            .option("header", True)
            .csv(str(raw / (file + ".csv"))),
            "silver." + file.split("/")[-1],
        )
    for n, schema in [
        (
            "users",
            "user_id string,signup_ts timestamp,city string,state string,age_band string,acquisition_channel string",
        ),
        ("profiles", "profile_id string,user_id string,is_kids boolean"),
    ]:
        save(
            s.read.schema(schema).json(str(raw / "app" / (n + ".json"))), "silver." + n
        )
    cdn(s)


if __name__ == "__main__":
    cli(run)
