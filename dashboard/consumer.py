"""Separate consumer group for real, rolling activity from producers/live.py."""
import csv
import json
import os
import time
from collections import Counter, deque
from datetime import datetime, timezone, timedelta
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from psycopg2.extras import Json
from dashboard.server import connect

IST = timezone(timedelta(hours=5, minutes=30))
RAW = Path("data/raw")
TOPICS = ["ott.live.plays", "ott.live.ads"]


def metrics(events, names, caps, now, lag):
    active, titles, excess, frequency = set(), Counter(), Counter(), Counter()
    impressions = cost = 0
    for stamp, row in events:
        if not now-timedelta(seconds=60) < stamp <= now:
            continue
        if "content_id" in row:
            active.add(row["user_id"])
            titles[names.get(row["content_id"],row["content_id"])] += 1
        else:
            impressions += 1
            cost += int(row["cpm_inr"])
            key = row["user_id"], row["campaign_id"]
            frequency[key] += 1
            if frequency[key] > caps.get(key[1], 5):
                excess[key[1]] += 1
    starts = sum(titles.values())
    return dict(time=now.isoformat(timespec="seconds"), users=len(active),
                starts=starts, impressions=impressions, spend=round(cost/1000,2),
                events=starts+impressions, top=titles.most_common(5),
                alerts=excess.most_common(5), lag=lag)


def save(db, row):
    with db, db.cursor() as c:
        c.execute("INSERT INTO sb_live(payload) VALUES (%s)", (Json(row),))
        c.execute("DELETE FROM sb_live WHERE saved_at < now()-interval '10 minutes'")


def run():
    names = {x["content_id"]: x["title"] for x in json.loads(
        (RAW/"content/catalog_2026-10-01.json").read_text())}
    with (RAW/"ads/ad_campaigns.csv").open() as f:
        caps = {r["campaign_id"]:int(r["daily_frequency_cap"]) for r in csv.DictReader(f)}
    db = connect()
    with db, db.cursor() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS sb_live(
                   saved_at timestamptz DEFAULT now(), payload jsonb NOT NULL)""")
    client = Consumer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
                       "group.id":"streambharat-dashboard-v1","auto.offset.reset":"latest",
                       "enable.auto.commit":False})
    client.subscribe(TOPICS)
    events = deque()
    due = time.monotonic()+5
    received = False
    try:
        while True:
            msg = client.poll(0.25)
            if msg is not None and not msg.error():
                row = json.loads(msg.value())
                stamp = datetime.fromisoformat(row.get("event_ts") or row["ad_break_ts"])
                events.append((stamp,row))
                received = True
            if time.monotonic() < due or not received:
                continue
            now = datetime.now(IST).replace(tzinfo=None)
            events = deque(pair for pair in events if pair[0]>now-timedelta(seconds=60))
            lag = 0
            for part in client.position(client.assignment()):
                if part.offset < 0:
                    continue
                _, high = client.get_watermark_offsets(TopicPartition(part.topic,part.partition),timeout=3)
                lag += max(0,high-part.offset)
            if events:
                save(db, metrics(events,names,caps,now,lag))
            client.commit(asynchronous=False)
            due = time.monotonic()+5
            received = False
    finally:
        client.close()
        db.close()


if __name__ == "__main__":
    run()
