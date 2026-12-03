"""
Pattern 1: impossible travel. Alert when a card's consecutive in-person swipes (by event time)
are too far apart for the time between them: speed > 900 km/h, or no time between them at
all but some distance.

Each card's in-person swipes are kept in a Redis sorted set scored by event_time, so a late
swipe is stored at its correct place in the card's history. A new swipe is compared with
the swipe just BEFORE it and the swipe just AFTER it:
  - before -> new:  the new swipe is the later one, so it is the one reported
  - new -> after:   only happens when the new swipe arrived late; the AFTER swipe is reported

Distance is computed by hand with the haversine formula and an Earth radius of 6371 km, as
the README specifies. (ds3022 07_redis/geosearch.py uses Redis GEODIST, but Redis uses a
slightly different Earth radius, which could tip a swipe that is right at 900 km/h.)

Redis keys:
  it:swipes:<card_id>   sorted set  member = "txn_id|lat|lon", score = event_time in ms
  it:alerted:<txn_id>   string      set once, so the same swipe is never reported twice

Not handled (optional): cardholder notes about shared cards.
"""

import math

MAX_SPEED_KMH = 900
EARTH_RADIUS_KM = 6371
KEY_TTL_SECS = 30 * 60    # real seconds; a whole round is ~19 real minutes, so the card's whole day is kept
MS_PER_HOUR = 60 * 60 * 1000


def haversine_km(lat1, lon1, lat2, lon2):
    """Great-circle distance in km between two points given in degrees."""
    lat1, lon1, lat2, lon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    a = (math.sin((lat2 - lat1) / 2) ** 2
         + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2)
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def is_impossible(earlier, later):
    """earlier/later: dicts with lat, lon, ms. True if getting from one to the other is too fast."""
    km = haversine_km(earlier["lat"], earlier["lon"], later["lat"], later["lon"])
    hours = (later["ms"] - earlier["ms"]) / MS_PER_HOUR
    if hours == 0:
        return km > 0
    return km / hours > MAX_SPEED_KMH


def parse(member, score):
    """Turn a sorted-set entry back into a swipe dict."""
    txn_id, lat, lon = member.decode().split("|")
    return {"txn_id": txn_id, "lat": float(lat), "lon": float(lon), "ms": int(score)}


def check_swipe(r, swipe, event_ms):
    """Run pattern 1 on one swipe. Returns a list with 0, 1 or 2 alerts."""
    if swipe["channel"] != "in_person":
        return []  # online swipes use the merchant's address, not where the card was

    card = swipe["card_id"]
    key = f"it:swipes:{card}"
    me = {"txn_id": swipe["txn_id"], "lat": swipe["lat"], "lon": swipe["lon"], "ms": event_ms}
    member = f"{me['txn_id']}|{me['lat']}|{me['lon']}"

    # One round trip: store this swipe, refresh the TTL, and fetch its neighbours.
    # BEFORE: latest swipes at or before this time (2, since one of them may be this swipe).
    # AFTER:  earliest swipe strictly after this time. "(" means "not including". Swipes at the
    #         exact same time only count as BEFORE, so a same-time pair is checked only once.
    pipe = r.pipeline()
    pipe.zadd(key, {member: event_ms})
    pipe.expire(key, KEY_TTL_SECS)
    pipe.zrevrangebyscore(key, event_ms, "-inf", start=0, num=2, withscores=True)
    pipe.zrangebyscore(key, f"({event_ms}", "+inf", start=0, num=1, withscores=True)
    _, _, before, after = pipe.execute()

    before = [parse(m, s) for m, s in before if m.decode() != member]
    after = [parse(m, s) for m, s in after]

    alerts = []
    if before and is_impossible(before[0], me):
        alerts += make_alert(r, card, me)
    if after and is_impossible(me, after[0]):
        alerts += make_alert(r, card, after[0])
    return alerts


def make_alert(r, card, later):
    """Build the alert for the later swipe of an impossible pair, once per swipe."""
    first_time = r.set(f"it:alerted:{later['txn_id']}", 1, nx=True, ex=KEY_TTL_SECS)
    if not first_time:
        return []
    return [{
        "pattern": "impossible_travel",
        "card_id": card,
        "txn_ids": [later["txn_id"]],
        "event_ms": later["ms"],  # main.py turns this into the event_time string for /alert
    }]
