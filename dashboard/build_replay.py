"""Build aggregate-only, rolling one-hour windows for the replay demonstration."""
import csv
import json
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path

root = Path(__file__).resolve().parents[1] / 'data/raw'
start = datetime(2026, 10, 1)
end = start + timedelta(days=7)
def bucket(t):
    return int((datetime.fromisoformat(t)-start).total_seconds()//900)

def read_csv(name):
    with (root/name).open() as f:
        yield from csv.DictReader(f)

def build():
    names = {}
    for row in json.loads((root/'content/catalog_2026-10-01.json').read_text()):
        names[row['content_id']] = row['title']
        for season in row.get('seasons', []):
            for ep in season['episodes']:
                names[ep['content_id']] = row['title']
    plays = defaultdict(Counter)
    ads = defaultdict(Counter)
    watch, cash, hits, starts = Counter(), Counter(), Counter(), Counter()
    viewers = defaultdict(set)
    seen, last = set(), {}
    for day in range(-1,7):
        p = root / f'player/playback_{(start+timedelta(days=day)).date()}.json'
        for e in sorted(map(json.loads,p.read_text().splitlines()),key=lambda e:e['server_ts']):
            if e['event_id'] in seen:
                continue
            seen.add(e['event_id'])
            k = bucket(e['server_ts'])
            key = e['profile_id'],e['device_id'],e['content_id']
            pos = e['position_sec']
            ts = datetime.fromisoformat(e['client_ts'])
            old,prev = last.get(key,(ts,0))
            last[key] = ts,pos
            hits[k] += 1
            if e['event_type']=='start':
                starts[k]+=1
            if e['event_type'] in ('complete','heartbeat'):
                seconds = min(300,max(0,pos-(prev if timedelta()<=ts-old<timedelta(minutes=30) else 0)))
                if seconds:
                    viewers[k].add(e['user_id'])
                    plays[k][names.get(key[-1],key[-1])] += seconds
                    watch[k] += seconds
    caps = {r['campaign_id']:int(r['daily_frequency_cap']) for r in read_csv('ads/ad_campaigns.csv')}
    counts, impressions = Counter(), Counter()
    for r in sorted(read_csv('ads/ad_impressions.csv'),key=lambda r:r['ad_break_ts']):
        t,c = r['ad_break_ts'],r['campaign_id']
        key = t[:10],r['user_id'],c
        counts[key]+=1
        impressions[bucket(t)]+=1
        if counts[key]>caps[c]:
            ads[bucket(t)][c]+=1
    for r in read_csv('billing/gateway_settlements.csv'):
        cash[bucket(r['settled_ts'])]+=int(r['amount_inr'])
    frames=[]
    for i in range(3, int((end-start).total_seconds()/900)):
        indices=range(i-3,i+1)
        def total(c):
            return sum(c[j] for j in indices)
        def top(c):
            return sum((c[j] for j in indices),Counter()).most_common(5)
        frames.append(dict(time=(start+timedelta(minutes=15*(i+1))).isoformat(),
            users=len(set.union(*(viewers[j] for j in indices))),hours=round(total(watch)/3600,2),
            receipts=total(cash),impressions=total(impressions),events=total(hits),starts=total(starts),
            top=top(plays),alerts=top(ads)))
    return frames

if __name__ == '__main__':
    Path(__file__).with_name('replay.json').write_text(json.dumps(build(),separators=(',',':')))
