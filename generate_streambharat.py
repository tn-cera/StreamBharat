"""StreamBharat OTT dataset generator (fixed seed => identical files every run).

Subscriptions: 2025-05-01 to 2026-10-31. Playback, search and ads: 2026-07-01 to 2026-10-31.
CDN logs: September 2026. Writes data/raw/. See README.md for the file list.
"""
import csv, json, math, os, random, zlib, bisect
from datetime import date, datetime, timedelta
from collections import defaultdict, Counter

SEED = 101
rnd = random.Random(SEED)
OUT = "data/raw"
SUB_START, END = date(2025, 5, 1), date(2026, 10, 31)
PB_START = date(2026, 7, 1)
T_END = datetime(2026, 10, 31, 23, 59, 59)
PB_DAYS = [PB_START + timedelta(i) for i in range((END - PB_START).days + 1)]
FINAL_DAY = date(2026, 9, 27)
LOSS_DAY = date(2026, 9, 12)                 # app bug: events held back and re-sent on 5 Oct
HB = 300                                     # heartbeat every 5 minutes
for sub in ["app", "player", "billing", "ads", "cdn", "content", "search", "reference"]:
    os.makedirs(f"{OUT}/{sub}", exist_ok=True)
F = {}


def crc(s):
    return zlib.crc32(s.encode())


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S")


# ------------------------------------------------------------------ geography
CITIES = [("Mumbai", "Maharashtra", 18), ("Pune", "Maharashtra", 9), ("Nagpur", "Maharashtra", 3), ("Delhi", "Delhi", 12),
          ("Lucknow", "Uttar Pradesh", 5), ("Jaipur", "Rajasthan", 4), ("Bengaluru", "Karnataka", 10), ("Chennai", "Tamil Nadu", 8),
          ("Hyderabad", "Telangana", 8), ("Kochi", "Kerala", 4), ("Kolkata", "West Bengal", 7), ("Ahmedabad", "Gujarat", 5),
          ("Bhopal", "Madhya Pradesh", 3), ("Patna", "Bihar", 4)]
CITY_STATE = {c: s for c, s, _ in CITIES}
STATE_LANG = {"Maharashtra": ["Hindi", "Marathi"], "Delhi": ["Hindi", "English"], "Uttar Pradesh": ["Hindi"], "Rajasthan": ["Hindi"],
              "Karnataka": ["Kannada", "Hindi", "English"], "Tamil Nadu": ["Tamil", "English"], "Telangana": ["Telugu", "Hindi"],
              "Kerala": ["Malayalam", "English"], "West Bengal": ["Bengali", "Hindi"], "Gujarat": ["Hindi", "English"],
              "Madhya Pradesh": ["Hindi"], "Bihar": ["Hindi"]}
LANGS = ["Hindi", "Marathi", "Tamil", "Telugu", "Bengali", "Kannada", "Malayalam", "English"]

# ------------------------------------------------------------------ catalog
GENRES_STD = ["Drama", "Comedy", "Romantic Comedy", "Thriller", "Action", "Crime", "Horror", "Family", "Documentary", "Kids", "Sports", "Mythology"]
GENRE_DIRTY = {"Romantic Comedy": ["Romantic Comedy", "Rom-Com", "romcom", "RomCom"], "Thriller": ["Thriller", "thriller", "Suspense Thriller"],
               "Action": ["Action", "action", "ACTION"], "Kids": ["Kids", "Kids & Family", "kids"], "Documentary": ["Documentary", "Docu", "documentary"],
               "Crime": ["Crime", "Crime Drama"], "Drama": ["Drama", "drama"]}
FIRST = ["Aarav", "Ishaan", "Kabir", "Meera", "Ananya", "Riya", "Vikram", "Arjun", "Sana", "Tara", "Rohan", "Kavya", "Dev", "Nisha", "Aditi", "Neel"]
LAST = ["Kapoor", "Rao", "Menon", "Joshi", "Bose", "Iyer", "Shetty", "Khanna", "Desai", "Nair", "Reddy", "Sen", "Patil", "Malhotra"]
W1 = ["Raat", "Sapne", "Kahani", "Mumbai", "Dilli", "Chakra", "Toofan", "Sangam", "Kinara", "Agni", "Dhoop", "Saaya", "Lehren", "Raasta", "Udaan",
      "Ghoomar", "Pehchaan", "Chaand", "Mitti", "Jugnu", "Barsaat", "Taara", "Safar", "Khel"]
W2 = ["Diaries", "Nights", "Express", "Files", "Story", "Rising", "Returns", "Chronicles", "Club", "Wala", "Ki Kahani", "Junction", "Gang", "Kingdom"]
PARTNERS = [(f"PT{k:02d}", n, share, mg) for k, (n, share, mg) in enumerate([
    ("Sahyadri Studios", 40, 2500000), ("Konark Films", 35, 1500000), ("Deccan Talkies", 45, 3000000), ("Ganga Motion Pictures", 30, 800000),
    ("Malabar Frames", 40, 1200000), ("Brahmaputra Media", 35, 600000), ("Western Ghats Entertainment", 50, 4000000), ("Indus Originals", 0, 0),
    ("Sundarbans Docs", 30, 300000), ("Kaveri Cinema", 40, 1000000), ("Thar Pictures", 35, 700000), ("Cricket Board Media Rights", 60, 6000000)], 1)]
cat = []          # top-level titles
items = []        # playable items: movie / episode / live
cid = 1


def title_name():
    return f"{rnd.choice(W1)} {rnd.choice(W2)}" if rnd.random() < 0.7 else f"{rnd.choice(W1)} {rnd.choice(W1)}"


def cast_list():
    return [{"name": f"{rnd.choice(FIRST)} {rnd.choice(LAST)}", "role": r} for r in rnd.sample(["lead", "lead", "supporting", "supporting", "director"], rnd.randint(2, 5))]


def dirty_genres(gs):
    return [rnd.choice(GENRE_DIRTY.get(g, [g])) for g in gs]


used_names = set()
for k in range(330):                                   # movies
    lang = rnd.choices(LANGS, weights=[40, 8, 12, 12, 7, 6, 6, 9])[0]
    g = rnd.sample(GENRES_STD[:9] + ["Family", "Mythology"], rnd.randint(1, 3))
    nm = title_name()
    while nm in used_names:
        nm = title_name()
    used_names.add(nm)
    langs = [lang] + ([x for x in rnd.sample(LANGS, 2) if x != lang] if rnd.random() < 0.35 else [])
    rel = date(2015, 1, 1) + timedelta(days=rnd.randint(0, (date(2026, 10, 15) - date(2015, 1, 1)).days))
    t = dict(content_id=f"CNT{cid:05d}", title=nm, type="movie", languages=langs, genres_std=g, genres=dirty_genres(g), cast=cast_list(),
             release_date=rel, age_rating=rnd.choices(["U", "7+", "13+", "16+", "18+"], weights=[15, 10, 35, 25, 15])[0],
             partner_id=rnd.choice(PARTNERS[:11])[0], tier=rnd.choice(["premium", "premium", "free"]), duration_sec=rnd.randint(95, 170) * 60,
             pop=rnd.paretovariate(1.3) * (3 if rel > date(2026, 1, 1) else 1), seasons=None)
    cid += 1
    cat.append(t)
    items.append(t)
BIG_SERIES = None
for k in range(55):                                     # series
    lang = rnd.choices(LANGS, weights=[40, 8, 12, 12, 7, 6, 6, 9])[0]
    g = rnd.sample(["Drama", "Thriller", "Crime", "Comedy", "Romantic Comedy", "Horror", "Family"], rnd.randint(1, 2))
    nm = title_name() if k else "Dharavi Nights"
    used_names.add(nm)
    rel = date(2020, 1, 1) + timedelta(days=rnd.randint(0, 2300)) if k else date(2026, 8, 14)
    ser = dict(content_id=f"CNT{cid:05d}", title=nm, type="series", languages=[lang] + (["Hindi"] if lang != "Hindi" and rnd.random() < 0.4 else []),
               genres_std=g, genres=dirty_genres(g), cast=cast_list(), release_date=rel, age_rating=rnd.choice(["13+", "16+", "16+", "18+"]),
               partner_id=rnd.choice(PARTNERS[:8])[0] if k else "PT08", tier="premium" if rnd.random() < 0.75 or k == 0 else "free",
               pop=rnd.paretovariate(1.2) * (12 if k == 0 else 1), seasons=[])
    cid += 1
    cat.append(ser)
    for s in range(1, (1 if k == 0 else rnd.randint(1, 3)) + 1):
        eps = []
        n_ep = 8 if k == 0 else rnd.randint(5, 10)
        for e in range(1, n_ep + 1):
            ep = dict(content_id=f"CNT{cid:05d}", title=f"{nm} S{s}E{e}", type="episode", series_id=ser["content_id"], season=s, episode_no=e,
                      duration_sec=rnd.randint(24, 52) * 60, release_date=rel + timedelta(days=(s - 1) * 365), series=ser)
            cid += 1
            eps.append(ep)
            items.append(ep)
        ser["seasons"].append({"season": s, "episodes": eps})
    if k == 0:
        BIG_SERIES = ser
LIVE = []
for k, (nm, d) in enumerate([("Cricket: India vs Australia, 1st T20", date(2026, 9, 6)), ("Cricket: India vs England, Semi-final", date(2026, 9, 20)),
                             ("Cricket: India vs Australia, Final", FINAL_DAY), ("Kabaddi League Final", date(2026, 8, 30))]):
    t = dict(content_id=f"CNT{cid:05d}", title=nm, type="live", languages=["Hindi", "English", "Tamil", "Telugu"], genres_std=["Sports"],
             genres=["Sports"], cast=[], release_date=d, age_rating="U", partner_id="PT12", tier="premium" if k != 3 else "free",
             duration_sec=4 * 3600, pop=0, seasons=None)
    cid += 1
    cat.append(t)
    items.append(t)
    LIVE.append(t)
LIVE_FINAL = LIVE[2]
ITEM = {i["content_id"]: i for i in items}
CAT = {t["content_id"]: t for t in cat}
F["titles"] = len(cat)
F["playable_items"] = len(items)
F["big_series"] = (BIG_SERIES["content_id"], BIG_SERIES["title"])
F["final_content_id"] = LIVE_FINAL["content_id"]

# tier / partner changes (Q8) and licences
TIER_CHANGES = [(t["content_id"], date(2026, 7, 1) + timedelta(days=rnd.randint(0, 60)), "free")
                for t in rnd.sample([t for t in cat if t["type"] == "movie" and t["tier"] == "premium"], 15)]
PARTNER_CHANGES = [(t["content_id"], date(2026, 8, 1), "PT10") for t in rnd.sample([t for t in cat if t["type"] == "movie" and t["partner_id"] == "PT03"], 5)]
F["tier_changes"] = [(c, d.isoformat()) for c, d, _ in TIER_CHANGES]
F["partner_changes"] = [(c, d.isoformat()) for c, d, _ in PARTNER_CHANGES]
licences = []
LIC_END = {}
for t in cat:
    for st in sorted(set(CITY_STATE.values())):
        endd = date(2028, 12, 31)
        if t["type"] == "movie" and crc(t["content_id"] + st) % 40 == 0:
            endd = date(2026, 9, 1) + timedelta(days=crc(t["content_id"]) % 25)
            LIC_END[(t["content_id"], st)] = endd
        licences.append([t["content_id"], st, max(t["release_date"], date(2015, 1, 1)).isoformat(), endd.isoformat()])
F["licences_ending_in_window"] = len(LIC_END)


def tier_at(cid_, d):
    t = CAT.get(cid_) or CAT.get(ITEM[cid_].get("series_id"))
    tier = t["tier"]
    for c, when, new in TIER_CHANGES:
        if c == t["content_id"] and d >= when:
            tier = new
    return tier


# ------------------------------------------------------------------ users, profiles, devices
N_USERS = 2500
users = []
for i in range(N_USERS):
    city = rnd.choices([c for c, _, _ in CITIES], weights=[w for _, _, w in CITIES])[0]
    st = CITY_STATE[city]
    signup = datetime(2025, 1, 1) + timedelta(seconds=rnd.randint(0, int((datetime(2026, 10, 15) - datetime(2025, 1, 1)).total_seconds())))
    u = dict(user_id=f"U{i + 1:06d}", signup=signup, city=city, state=st, age_band=rnd.choices(["18-24", "25-34", "35-44", "45-54", "55+"], weights=[22, 34, 24, 12, 8])[0],
             channel=rnd.choices(["organic", "google_ads", "social", "telecom_bundle", "referral"], weights=[35, 20, 20, 15, 10])[0],
             langs=STATE_LANG[st][:], engagement=min(0.85, rnd.betavariate(2, 5) + 0.05), profiles=[], devices=[], sharer=False)
    if rnd.random() < 0.3:
        u["langs"].append("English")
    n_prof = rnd.choices([1, 2, 3, 4], weights=[45, 30, 15, 10])[0]
    for p in range(n_prof):
        u["profiles"].append(dict(profile_id=f"{u['user_id']}-P{p + 1}", is_kids=(p > 0 and rnd.random() < 0.3)))
    nd = rnd.choices([1, 2, 3], weights=[50, 35, 15])[0]
    for d in range(nd):
        dt = rnd.choices(["android", "ios", "smart_tv", "web"], weights=[55, 15, 20, 10])[0]
        off = 0
        r = rnd.random()
        if r < 0.03:
            off = rnd.choice([3600 * rnd.randint(2, 9), -3600 * rnd.randint(1, 6), 86400 * 365 * rnd.choice([-1, 1]), 330 * 60])
        u["devices"].append(dict(device_id=f"DV{crc(u['user_id'] + str(d)) % 10**8:08d}", type=dt, offset=off, city=city))
    users.append(u)
sharers = rnd.sample(users, int(N_USERS * 0.04))
for u in sharers:
    u["sharer"] = True
    others = [c for c, _, _ in CITIES if c != u["city"]]
    for k in range(rnd.randint(3, 5)):
        u["devices"].append(dict(device_id=f"DV{crc(u['user_id'] + 'S' + str(k)) % 10**8:08d}", type=rnd.choice(["android", "smart_tv", "android"]),
                                 offset=0, city=rnd.choice(others)))
USER = {u["user_id"]: u for u in users}
F["users"] = N_USERS
F["sharer_accounts"] = len(sharers)
F["skewed_clock_devices"] = sum(1 for u in users for d in u["devices"] if d["offset"])

# ------------------------------------------------------------------ subscriptions
PRICES = {"basic": 149, "premium": 299}
SCREENS = {"free": 1, "basic": 2, "premium": 4}
GATEWAYS = ["PayKaro", "UPI-Autopay", "AppStore", "PlayStore"]
sub_events = []
settle = []
status_timeline = defaultdict(list)   # user -> list of (date_from, plan or 'free')
cancel_dates = {}


def ev(u, et, plan, t, gw):
    rec = {"user_id": u["user_id"], "event_type": et, "plan": plan, "price": PRICES.get(plan, 0) if et in ("subscribe", "renew", "upgrade", "downgrade") else 0,
           "event_ts": iso(t), "gateway": gw}
    sub_events.append(rec)
    if rnd.random() < 0.02:
        sub_events.append(dict(rec))                    # duplicate delivery
    if rec["price"] and t <= T_END - timedelta(days=3):
        r = rnd.random()
        if r < 0.005:
            pass                                        # never settled
        else:
            settle.append([gw, u["user_id"], rec["price"], iso(t + timedelta(days=rnd.randint(1, 3), hours=rnd.randint(0, 12))), et])
            if r > 0.997:
                settle.append([gw, u["user_id"], rec["price"], iso(t + timedelta(days=rnd.randint(2, 4))), et])   # double settlement


for u in users:
    t = max(u["signup"], datetime(2025, 5, 1))
    plan = "free"
    gw = rnd.choice(GATEWAYS)
    status_timeline[u["user_id"]].append((t.date(), "free"))
    # trial at signup
    if u["signup"] >= datetime(2025, 5, 1) and rnd.random() < 0.4:
        ev(u, "trial_start", "premium", u["signup"] + timedelta(minutes=5), gw)
        status_timeline[u["user_id"]].append((u["signup"].date(), "premium"))
        t = u["signup"] + timedelta(days=7)
        if rnd.random() < 0.55:
            plan = rnd.choice(["basic", "premium"])
            ev(u, "subscribe", plan, t, gw)
            status_timeline[u["user_id"]].append((t.date(), plan))
        else:
            status_timeline[u["user_id"]].append((t.date(), "free"))
    while t < T_END:
        if plan == "free":
            t += timedelta(days=rnd.randint(10, 60))
            if t >= T_END:
                break
            if rnd.random() < 0.18 + u["engagement"] * 0.25:
                plan = rnd.choices(["basic", "premium"], weights=[60, 40])[0]
                gw = rnd.choice(GATEWAYS)
                ev(u, "subscribe", plan, t, gw)
                status_timeline[u["user_id"]].append((t.date(), plan))
            continue
        t += timedelta(days=30)
        if t >= T_END:
            break
        churn_p = 0.10 - 0.09 * u["engagement"]
        r = rnd.random()
        if r < 0.055:                                    # payment failure
            ev(u, "payment_failed", plan, t, gw)
            if rnd.random() < 0.7:
                t2 = t + timedelta(days=rnd.randint(1, 6), hours=rnd.randint(0, 20))
                ev(u, "renew", plan, t2, gw)
                continue
            ct = t + timedelta(days=7)
            ev(u, "cancel", plan, ct, gw)
            cancel_dates.setdefault(u["user_id"], []).append((ct.date(), "involuntary"))
            status_timeline[u["user_id"]].append((ct.date(), "free"))
            plan = "free"
            t = ct
            continue
        if r < 0.055 + churn_p:
            ct = t - timedelta(days=rnd.randint(0, 5))
            ev(u, "cancel", plan, ct, gw)
            cancel_dates.setdefault(u["user_id"], []).append((ct.date(), "voluntary"))
            status_timeline[u["user_id"]].append((t.date(), "free"))
            plan = "free"
            continue
        if r < 0.055 + churn_p + 0.01:
            ev(u, "pause", plan, t, gw)
            status_timeline[u["user_id"]].append((t.date(), "paused"))
            t += timedelta(days=30)
            if t >= T_END:
                break
            ev(u, "resume", plan, t, gw)
            ev(u, "renew", plan, t + timedelta(minutes=1), gw)
            status_timeline[u["user_id"]].append((t.date(), plan))
            continue
        if plan == "basic" and r > 0.975:
            plan = "premium"
            ev(u, "upgrade", plan, t, gw)
            status_timeline[u["user_id"]].append((t.date(), plan))
            continue
        if plan == "premium" and r > 0.985:
            plan = "basic"
            ev(u, "downgrade", plan, t, gw)
            status_timeline[u["user_id"]].append((t.date(), plan))
            continue
        ev(u, "renew", plan, t, gw)
F["subscription_events"] = len(sub_events)
F["voluntary_cancels"] = sum(1 for v in cancel_dates.values() for _, k in v if k == "voluntary")
F["involuntary_cancels"] = sum(1 for v in cancel_dates.values() for _, k in v if k == "involuntary")


def plan_on(u, d):
    pl = "free"
    for dd, p in status_timeline[u["user_id"]]:
        if dd <= d:
            pl = p
        else:
            break
    return pl


for u in users:
    status_timeline[u["user_id"]].sort(key=lambda x: x[0])


def engagement_on(u, d):
    e = u["engagement"]
    for cd, kind in cancel_dates.get(u["user_id"], []):
        if kind == "voluntary" and timedelta(0) <= cd - d <= timedelta(days=35):
            e *= max(0.08, ((cd - d).days / 35) ** 1.3)     # watching fades before a voluntary cancel
        if timedelta(0) < d - cd <= timedelta(days=60):
            e *= 0.5
    return e


# ------------------------------------------------------------------ content sampling per language
def build_sampler(pool):
    keys, cum, t = [], [], 0.0
    for it in pool:
        t += it["pop"]
        keys.append(it)
        cum.append(t)
    return keys, cum


SAMPLERS = {}
for lang in LANGS:
    pool = [t for t in cat if t["type"] in ("movie", "series") and lang in t["languages"]]
    SAMPLERS[lang] = build_sampler(pool)
KIDS_POOL = build_sampler([t for t in cat if t["type"] in ("movie", "series") and t["age_rating"] in ("U", "7+")])
ADULT = [t for t in cat if t["age_rating"] in ("16+", "18+") and t["type"] == "movie"]


def pick_title(u, prof, d):
    if prof["is_kids"]:
        keys, cum = KIDS_POOL
    else:
        keys, cum = SAMPLERS[rnd.choice(u["langs"])]
    for _ in range(10):
        t = keys[bisect.bisect(cum, rnd.random() * cum[-1])]
        if t["release_date"] <= d:
            if t is BIG_SERIES and d < BIG_SERIES["release_date"]:
                continue
            return t
    return keys[0]


# ------------------------------------------------------------------ playback, search, ads, ratings
pb_by_day = defaultdict(list)         # server date -> events
ev_seq = 1
sess_log = []                          # (user, profile, device, content, start, minutes) for facts
search_rows, rating_rows = [], []
ad_breaks, ad_imps = [], []
CAMPAIGNS = []
ADVERTISERS = ["Swaad Masale", "Raftaar Bikes", "Sitara Jewellers", "Kirana Kart", "Pragati Bank", "Chai Pe Charcha Tea", "Urja Energy Drink",
               "Ghar Ghar Paints", "Mitra Insurance", "Tez Mobile", "Shubh Gold Loans", "Nimbu Fresh Soap"]
for k, adv in enumerate(ADVERTISERS, 1):
    s = PB_START + timedelta(days=rnd.randint(0, 80))
    e = s + timedelta(days=rnd.randint(14, 45))
    if k in (2, 7, 9, 11):                                   # run-of-network campaigns cover the whole period
        s, e = PB_START, END
    CAMPAIGNS.append(dict(campaign_id=f"CMP{k:03d}", advertiser=adv, budget_inr=rnd.choice([200000, 500000, 800000, 1200000]), start=s, end=min(e, END),
                          cap=rnd.choice([2, 3, 3, 4]), target=["ALL"] if k in (2, 7, 9, 11) else rnd.sample(["Drama", "Comedy", "Thriller", "Sports", "Family", "Romantic Comedy", "Action"], rnd.randint(1, 3)),
                          cpm=rnd.choice([120, 150, 180, 220, 260])))
CAP_BREAKER = "CMP007"
CAMP = {c["campaign_id"]: c for c in CAMPAIGNS}
imp_count = Counter()
APP_VERSIONS = {"android": ["7.0.4", "7.1.0", "7.2.1", "7.3.0"], "ios": ["6.8.2", "6.9.0"], "smart_tv": ["3.4.1", "3.5.0"], "web": ["web-2026.07", "web-2026.09"]}
KIDS_BUG_VERSION = "7.1.0"
kids_violations = 0
offline_sessions = 0
lost_events = 0
WANTED = ["Kolhapur Kings", "Raat Ki Rani", "Bombay Blues 2", "Sher Shikari", "Pyaar Ka Panchnama 3 (fan)", "Kerala Kitchen Tales", "Rasoi Royale",
          "IPL Highlights", "Bigg Boss Live", "Dangal 2"]


def add_event(u, prof, dev, cid_, et, pos, real_t, ver, download=None, server=None):
    global ev_seq, lost_events
    srv = server or (real_t + timedelta(seconds=rnd.randint(0, 3)))
    if real_t.date() == LOSS_DAY and 14 <= real_t.hour < 22 and download is None:
        srv = datetime(2026, 10, 5, rnd.randint(9, 12), rnd.randint(0, 59), rnd.randint(0, 59))   # held back by an app bug
        lost_events += 1
    cl = real_t + timedelta(seconds=dev["offset"] + rnd.randint(-2, 2))
    e = {"event_id": f"E{ev_seq:010d}", "user_id": u["user_id"], "profile_id": prof["profile_id"], "device_id": dev["device_id"], "content_id": cid_,
         "event_type": et, "position_sec": int(pos), "client_ts": iso(cl), "server_ts": iso(srv), "ip_city": dev["city"], "device_type": dev["type"],
         "app_version": ver, "download_id": download}
    ev_seq += 1
    if srv.date() <= date(2026, 11, 3):
        pb_by_day[srv.date()].append(e)
        if rnd.random() < 0.006:
            pb_by_day[srv.date()].append(dict(e))          # duplicate
    return e


def watch(u, prof, dev, item, start, minutes, ver, d, free_user, download=None):
    """Emit events for watching one item; returns minutes actually played."""
    global offline_sessions
    dur = item["duration_sec"]
    resume = 0 if rnd.random() < 0.7 or item["type"] == "live" else rnd.randint(0, dur // 2)
    pos = resume
    t = start
    srv_delay = None
    if download:
        srv_delay = timedelta(days=rnd.randint(1, 5), hours=rnd.randint(0, 10))
    def srv(tt):
        return tt + srv_delay if srv_delay else None
    add_event(u, prof, dev, item["content_id"], "start", pos, t, ver, download, srv(t))
    played = 0
    overnight = rnd.random() < 0.004 and item["type"] != "live"
    total = minutes * 60 if not overnight else 9 * 3600
    elapsed = 0
    while elapsed < total:
        step = HB
        t += timedelta(seconds=step)
        elapsed += step
        r = rnd.random()
        if r < 0.03 and not overnight:
            add_event(u, prof, dev, item["content_id"], "pause", pos, t, ver, download, srv(t))
            t += timedelta(seconds=rnd.randint(60, 900))
            add_event(u, prof, dev, item["content_id"], "start", pos, t, ver, download, srv(t))
            continue
        if r < 0.06 and not overnight and item["type"] != "live":
            pos = min(dur - 30, pos + rnd.randint(120, 900))
            add_event(u, prof, dev, item["content_id"], "seek", pos, t, ver, download, srv(t))
            continue
        pos += step
        played += step
        if overnight and pos >= dur:
            pos = dur                                               # credits screen keeps "playing" all night
            add_event(u, prof, dev, item["content_id"], "heartbeat", pos, t, ver, download, srv(t))
            continue
        if pos >= dur and item["type"] != "live":
            add_event(u, prof, dev, item["content_id"], "complete", dur, t, ver, download, srv(t))
            return played, t, True
        add_event(u, prof, dev, item["content_id"], "heartbeat", pos, t, ver, download, srv(t))
        if free_user and not download and tier_at(item["content_id"], d) == "free" and int(played / 60) % 10 == 0:
            ad_break(u, prof, item, t, d)
    add_event(u, prof, dev, item["content_id"], "stop", pos, t, ver, download, srv(t))
    return played, t, False


br_seq = imp_seq = 1


def ad_break(u, prof, item, t, d):
    global br_seq, imp_seq
    bid = f"BR{br_seq:09d}"
    br_seq += 1
    top = CAT.get(item["content_id"]) or CAT[item["series_id"]]
    genres = top["genres_std"]
    live = [c for c in CAMPAIGNS if c["start"] <= d <= c["end"]]
    filled = None
    if live and rnd.random() < 0.86:
        cands = [c for c in live if set(c["target"]) & set(genres) or c["target"] == ["ALL"]]
        wrong = False
        if not cands:
            cands = []
        if rnd.random() < 0.03:
            off = [c for c in live if c not in cands]
            if off:
                cands, wrong = off, True
        c = rnd.choice(cands) if cands else None
        key = (u["user_id"], c["campaign_id"] if c else "", d)
        if c and imp_count[key] >= c["cap"] and c["campaign_id"] != CAP_BREAKER:
            others = [x for x in cands if imp_count[(u["user_id"], x["campaign_id"], d)] < x["cap"]]
            c = rnd.choice(others) if others else None
        if c:
            imp_count[(u["user_id"], c["campaign_id"], d)] += 1
            iid = f"IM{imp_seq:09d}"
            imp_seq += 1
            dur = rnd.choice([10, 15, 20, 30])
            ad_imps.append([iid, u["user_id"], prof["profile_id"], item["content_id"], c["campaign_id"], iso(t), dur, int(rnd.random() < 0.82), c["cpm"]])
            filled = iid
    ad_breaks.append([bid, u["user_id"], prof["profile_id"], item["content_id"], iso(t), int(filled is not None), filled or ""])


series_progress = {}
for d in PB_DAYS:
    for u in users:
        if u["signup"].date() > d:
            continue
        pl = plan_on(u, d)
        free_user = pl in ("free", "paused")
        eng = engagement_on(u, d)
        is_final = d == FINAL_DAY
        p_active = eng * (0.75 if free_user else 1.0)
        if d.weekday() >= 5:
            p_active *= 1.2
        n_sess = 0
        if rnd.random() < p_active:
            n_sess = 1 + (rnd.random() < 0.15)
        if u["sharer"] and not free_user:
            n_sess = rnd.randint(2, 4)                       # several households
        for s in range(n_sess):
            prof = rnd.choice(u["profiles"])
            dev = u["devices"][s % len(u["devices"])] if u["sharer"] else rnd.choice(u["devices"][:3])
            ver = rnd.choice(APP_VERSIONS[dev["type"]])
            hr = rnd.choices(range(24), weights=[3, 2, 1, 1, 1, 1, 2, 3, 3, 3, 3, 3, 4, 4, 4, 4, 5, 6, 8, 10, 12, 12, 9, 6])[0]
            if u["sharer"]:
                hr = rnd.choice([20, 21, 21, 22])
            start = datetime(d.year, d.month, d.day, hr, rnd.randint(0, 59), rnd.randint(0, 59))
            budget = max(8, rnd.lognormvariate(math.log(42), 0.6))
            download = None
            if dev["type"] in ("android", "ios") and rnd.random() < 0.04:
                download = f"DL{crc(u['user_id'] + str(start)) % 10**9:09d}"
                offline_sessions += 1
            t = start
            # kids profile + buggy version can play adult titles
            if prof["is_kids"] and ver == KIDS_BUG_VERSION and rnd.random() < 0.08:
                title = rnd.choice(ADULT)
                kids_violations += 1
            else:
                title = pick_title(u, prof, d)
            if title["type"] == "series":
                key = (prof["profile_id"], title["content_id"])
                eps = [e for s_ in title["seasons"] for e in s_["episodes"] if e["release_date"] <= d]
                if not eps:
                    continue
                idx = series_progress.get(key, 0)
                while budget > 5 and idx < len(eps):
                    played, t, done = watch(u, prof, dev, eps[idx], t + timedelta(seconds=rnd.randint(5, 40)), budget, ver, d, free_user, download)
                    budget -= played / 60
                    if done or rnd.random() < 0.3:
                        idx += 1
                    if not done and rnd.random() < 0.6:
                        break
                    if title is BIG_SERIES and idx >= 3 and rnd.random() < 0.35 and idx < 8:
                        break                                   # many viewers drop after episode 3
                series_progress[key] = idx
            else:
                watch(u, prof, dev, title, t, budget, ver, d, free_user, download)
            if rnd.random() < 0.04 and not prof["is_kids"]:
                rating_rows.append({"profile_id": prof["profile_id"], "content_id": title["content_id"], "rating": rnd.choices([1, 2, 3, 4, 5], weights=[5, 8, 20, 35, 32])[0],
                                    "ts": iso(t + timedelta(minutes=2))})
        # live final: most active-ish users tune in
        live_today = [l for l in LIVE if l["release_date"] == d]
        for lv in live_today:
            p = 0.75 if lv is LIVE_FINAL else 0.3
            if (not free_user or lv["tier"] == "free") and rnd.random() < p * (0.5 + eng):
                prof = u["profiles"][0]
                dev = rnd.choice(u["devices"][:3])
                ver = rnd.choice(APP_VERSIONS[dev["type"]])
                st = datetime(d.year, d.month, d.day, 19, rnd.randint(0, 40))
                watch(u, prof, dev, lv, st, rnd.randint(60, 230), ver, d, free_user or lv["tier"] == "free")
        # search
        if rnd.random() < p_active * 0.25:
            prof = rnd.choice(u["profiles"])
            for _ in range(rnd.randint(1, 3)):
                ts = datetime(d.year, d.month, d.day, rnd.randint(8, 23), rnd.randint(0, 59), rnd.randint(0, 59))
                r = rnd.random()
                if r < 0.1:
                    q = rnd.choice(WANTED)
                    res, click = 0, None
                else:
                    tt = pick_title(u, prof, d)
                    q = tt["title"]
                    rr = rnd.random()
                    if rr < 0.25:
                        q = q.lower()
                    elif rr < 0.4 and len(q) > 5:
                        i = rnd.randint(1, len(q) - 2)
                        q = q[:i] + q[i + 1:]                        # typo: missing letter
                    elif rr < 0.5:
                        q = q.replace("a", "aa", 1)                    # transliteration variant
                    elif rr < 0.6:
                        q = q.split()[0]
                    res = rnd.randint(1, 30) if rr >= 0.25 else rnd.randint(1, 30)
                    if 0.25 <= rr < 0.5 and rnd.random() < 0.5:
                        res = 0                                         # search engine fails on typos
                    click = tt["content_id"] if res and rnd.random() < 0.55 else None
                search_rows.append({"search_id": f"S{len(search_rows) + 1:08d}", "profile_id": prof["profile_id"], "query_text": "  " + q + " " if rnd.random() < 0.1 else q,
                                    "results_count": res, "clicked_content_id": click, "ts": iso(ts)})
F["playback_events"] = sum(len(v) for v in pb_by_day.values())
F["offline_sessions"] = offline_sessions
F["kids_profile_adult_sessions"] = kids_violations
F["events_held_back_loss_day"] = lost_events
F["ad_breaks"] = len(ad_breaks)
F["ad_impressions"] = len(ad_imps)
F["searches"] = len(search_rows)
F["cap_breaker"] = CAP_BREAKER

# ------------------------------------------------------------------ CDN logs (September 2026)
EDGES = {"edge-bom-01": "West", "edge-bom-02": "West", "edge-pnq-01": "West", "edge-del-01": "North", "edge-del-02": "North", "edge-lko-01": "North",
         "edge-blr-01": "South", "edge-blr-02": "South", "edge-maa-01": "South", "edge-hyd-01": "South", "edge-ccu-01": "East", "edge-pat-01": "East"}
CITY_EDGE = {"Mumbai": "bom", "Pune": "pnq", "Nagpur": "bom", "Delhi": "del", "Lucknow": "lko", "Jaipur": "del", "Bengaluru": "blr", "Chennai": "maa",
             "Hyderabad": "hyd", "Kochi": "maa", "Kolkata": "ccu", "Ahmedabad": "bom", "Bhopal": "del", "Patna": "pat"}
cdnA, cdnB = [], []
bad_lines = 0
for d, evs in pb_by_day.items():
    if not (date(2026, 9, 1) <= d <= date(2026, 9, 30)):
        continue
    for e in evs:
        if e["event_type"] != "heartbeat" or e["download_id"]:
            continue
        code = CITY_EDGE[e["ip_city"]]
        edge = f"edge-{code}-0{1 + crc(e['device_id']) % 2}" if f"edge-{code}-02" in EDGES else f"edge-{code}-01"
        q = rnd.choices(["480p", "720p", "1080p"], weights=[25, 45, 30])[0]
        bytes_ = int(HB * {"480p": 1.1e6, "720p": 2.5e6, "1080p": 5.0e6}[q] / 8 * rnd.uniform(0.85, 1.15))
        client = f"{crc(e['device_id']) & 0xffffffff:08x}"
        status = 200 if rnd.random() > 0.004 else rnd.choice([404, 503])
        seg = e["position_sec"] // 6
        ua = f"StreamBharat-{e['device_type'].replace('_', '')}/{e['app_version']}"
        if crc(e["device_id"]) % 2 == 0:
            ln = f"{e['server_ts']}Z {edge} {client} \"GET /v/{e['content_id']}/{q}/seg_{seg:05d}.ts HTTP/2\" {status} {bytes_} \"{ua}\""
            if rnd.random() < 0.002:
                ln = ln[: len(ln) // 2]
                bad_lines += 1
            cdnA.append(ln)
        else:
            epoch = int(datetime.fromisoformat(e["server_ts"]).timestamp())
            ln = "\t".join([str(epoch), edge.upper().replace("EDGE-", "POP_"), client, f"vod/{e['content_id']}/{q}/{seg}", str(status), str(bytes_), ua])
            if rnd.random() < 0.002:
                ln = ln.replace("\t", " ", 2)
                bad_lines += 1
            cdnB.append(ln)
with open(f"{OUT}/cdn/akashcdn_2026-09.log", "w") as f:
    f.write("\n".join(cdnA) + "\n")
with open(f"{OUT}/cdn/nimbusedge_2026-09.tsv", "w") as f:
    f.write("\n".join(cdnB) + "\n")
F["cdn_lines"] = (len(cdnA), len(cdnB))
F["cdn_bad_lines"] = bad_lines

# ------------------------------------------------------------------ write files
for d, evs in sorted(pb_by_day.items()):
    with open(f"{OUT}/player/playback_{d.isoformat()}.json", "w") as f:
        for e in evs:
            f.write(json.dumps(e) + "\n")
with open(f"{OUT}/app/users.json", "w") as f:
    for u in users:
        f.write(json.dumps({"user_id": u["user_id"], "signup_ts": iso(u["signup"]), "city": u["city"], "state": u["state"], "age_band": u["age_band"],
                            "acquisition_channel": u["channel"]}) + "\n")
with open(f"{OUT}/app/profiles.json", "w") as f:
    for u in users:
        for p in u["profiles"]:
            f.write(json.dumps({"profile_id": p["profile_id"], "user_id": u["user_id"], "is_kids": p["is_kids"]}) + "\n")
sub_events.sort(key=lambda r: r["event_ts"])
with open(f"{OUT}/billing/subscription_events.json", "w") as f:
    for r in sub_events:
        f.write(json.dumps(r) + "\n")
with open(f"{OUT}/billing/gateway_settlements.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["gateway", "user_id", "amount_inr", "settled_ts", "event_type"])
    w.writerows(sorted(settle, key=lambda r: r[3]))


def cat_json(t, snap):
    tier = t["tier"]
    partner = t["partner_id"]
    for c, when, new in TIER_CHANGES:
        if c == t["content_id"] and snap >= when:
            tier = new
    for c, when, new in PARTNER_CHANGES:
        if c == t["content_id"] and snap >= when:
            partner = new
    o = {"content_id": t["content_id"], "title": t["title"], "type": t["type"], "languages": t["languages"], "genres": t["genres"], "cast": t["cast"],
         "release_date": t["release_date"].isoformat(), "age_rating": t["age_rating"], "partner_id": partner, "tier": tier}
    if t["type"] == "series":
        o["seasons"] = [{"season": s["season"], "episodes": [{"content_id": e["content_id"], "episode_no": e["episode_no"], "title": e["title"],
                                                              "duration_sec": e["duration_sec"], "release_date": e["release_date"].isoformat()}
                                                             for e in s["episodes"] if e["release_date"] <= snap]} for s in s_list(t, snap)]
    else:
        o["duration_sec"] = t["duration_sec"]
    return o


def s_list(t, snap):
    return [s for s in t["seasons"] if s["episodes"][0]["release_date"] <= snap]


snap = date(2026, 5, 1)
while snap <= date(2026, 10, 1):
    with open(f"{OUT}/content/catalog_{snap.isoformat()}.json", "w") as f:
        json.dump([cat_json(t, snap) for t in cat if t["release_date"] <= snap + timedelta(days=31)], f, indent=1)
    snap = date(snap.year + (snap.month // 12), snap.month % 12 + 1, 1)
with open(f"{OUT}/content/licences.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["content_id", "region", "licence_start", "licence_end"])
    w.writerows(licences)
search_rows.sort(key=lambda r: r["ts"])
with open(f"{OUT}/search/search_logs.json", "w") as f:
    for r in search_rows:
        f.write(json.dumps(r) + "\n")
with open(f"{OUT}/app/ratings.json", "w") as f:
    for r in rating_rows:
        f.write(json.dumps(r) + "\n")
with open(f"{OUT}/ads/ad_breaks.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["break_id", "user_id", "profile_id", "content_id", "break_ts", "filled", "impression_id"])
    w.writerows(ad_breaks)
with open(f"{OUT}/ads/ad_impressions.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["impression_id", "user_id", "profile_id", "content_id", "campaign_id", "ad_break_ts", "duration_sec", "completed", "cpm_inr"])
    w.writerows(ad_imps)
with open(f"{OUT}/ads/ad_campaigns.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["campaign_id", "advertiser", "budget_inr", "start_date", "end_date", "daily_frequency_cap", "target_genres", "cpm_inr"])
    for c in CAMPAIGNS:
        w.writerow([c["campaign_id"], c["advertiser"], c["budget_inr"], c["start"].isoformat(), c["end"].isoformat(), c["cap"], "|".join(c["target"]), c["cpm"]])
ref = f"{OUT}/reference"
with open(f"{ref}/content_partners.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["partner_id", "name", "revenue_share_pct", "minimum_guarantee_inr_per_quarter"])
    w.writerows(PARTNERS)
with open(f"{ref}/cdn_rates.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["cdn", "region", "rate_inr_per_gb"])
    for cdn_, base in (("AkashCDN", 1.10), ("NimbusEdge", 0.95)):
        for rg in ("West", "North", "South", "East"):
            w.writerow([cdn_, rg, round(base * {"West": 1.0, "North": 1.05, "South": 1.0, "East": 1.2}[rg], 2)])
with open(f"{ref}/cdn_edges.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["edge", "pop_code", "region"])
    for e_, rg in EDGES.items():
        w.writerow([e_, e_.upper().replace("EDGE-", "POP_"), rg])
with open(f"{ref}/genre_mapping.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["raw_genre", "standard_genre"])
    for std, vs in GENRE_DIRTY.items():
        for v in vs:
            w.writerow([v, std])
with open(f"{ref}/city_state.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["city", "state"])
    for c, s, _ in CITIES:
        w.writerow([c, s])
with open(f"{ref}/plans.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["plan", "price_inr_per_month", "max_screens"])
    w.writerows([["free", 0, 1], ["basic", 149, 2], ["premium", 299, 4]])

# published metrics (computed at publish time from what had arrived by then)
pub_rows = []
for mth, pub in (("2026-07", datetime(2026, 8, 3)), ("2026-08", datetime(2026, 9, 3)), ("2026-09", datetime(2026, 10, 3))):
    act = defaultdict(set)
    for d, evs in pb_by_day.items():
        for e in evs:
            if e["server_ts"][:7] <= mth or True:
                rt = e["server_ts"]
                if rt < iso(pub) and e["client_ts"][:7] == mth and e["event_type"] in ("heartbeat", "complete"):
                    act[e["client_ts"][:10]].add(e["user_id"])
    days = [k for k in act if k.startswith(mth)]
    dau = round(sum(len(act[k]) for k in days) / max(1, len(days)), 1)
    mau = len(set().union(*[act[k] for k in days])) if days else 0
    pub_rows += [[mth, "avg_daily_active_users", dau, iso(pub)], [mth, "monthly_active_users", mau, iso(pub)]]
with open(f"{ref}/published_metrics.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["month", "metric", "value", "published_ts"])
    w.writerows(pub_rows)
F["published"] = pub_rows
with open("facts.json", "w") as f:
    json.dump(F, f, indent=1, default=str)
print("done")
