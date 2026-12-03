"""
Pattern 2: card testing. Alert when a card has 5 or more swipes under $2.00 within any
10-minute span of event time.

Why not the course's window examples? ds3022 06_kafka/windowing/synthetic_sliding_windows.py
uses fixed hopping windows and drops events that arrive after a window closes. The README
warns that fixed windows can split a burst in two, and some swipes here arrive hours late.
So this is written new: each card's tiny swipes are kept in a Redis sorted set scored by
event_time, and every new tiny swipe re-checks the swipes around it. A late swipe is simply
added at its correct time and can still complete a burst.

Redis keys (per card):
  ct:tiny:<card_id>    sorted set  member = txn_id, score = event_time in ms
  ct:alerts:<card_id>  sorted set  member = event_time of each alert sent, score = same
"""

TINY_AMOUNT = 2.00               # swipes strictly under $2.00 count
MIN_SWIPES = 5                   # 5 or more ...
WINDOW_MS = 10 * 60 * 1000       # ... within any 10-minute span
KEY_TTL_SECS = 30 * 60           # real seconds; a whole round is ~19 real minutes, so late swipes always find their history


def find_burst(entries):
    """
    entries: list of (txn_id, event_ms), sorted by event_ms.
    Returns (txn_ids in the burst, event_ms of the 5th swipe) for the EARLIEST 10-minute
    span holding 5 or more tiny swipes, or None if there is no such span.
    """
    for i in range(len(entries) - MIN_SWIPES + 1):
        start_ms = entries[i][1]
        fifth_ms = entries[i + MIN_SWIPES - 1][1]
        if fifth_ms - start_ms <= WINDOW_MS:
            txn_ids = [txn for txn, ms in entries[i:] if ms - start_ms <= WINDOW_MS]
            return txn_ids, fifth_ms
    return None


def check_swipe(r, swipe, event_ms):
    """Run pattern 2 on one swipe. Returns a list with 0 or 1 alerts."""
    if swipe["amount"] >= TINY_AMOUNT:
        return []

    card = swipe["card_id"]
    tiny_key = f"ct:tiny:{card}"
    alerts_key = f"ct:alerts:{card}"

    # One round trip to Redis: store this swipe, refresh the TTL, and read every tiny swipe
    # within 10 minutes either side of it (the only ones that can share a window with it).
    pipe = r.pipeline()
    pipe.zadd(tiny_key, {swipe["txn_id"]: event_ms})
    pipe.expire(tiny_key, KEY_TTL_SECS)
    pipe.zrangebyscore(tiny_key, event_ms - WINDOW_MS, event_ms + WINDOW_MS, withscores=True)
    nearby = pipe.execute()[2]

    entries = [(txn.decode(), int(ms)) for txn, ms in nearby]  # already sorted by score
    burst = find_burst(entries)
    if burst is None:
        return []
    txn_ids, fifth_ms = burst

    # One alert per incident: skip if we already alerted on this card within 10 minutes
    # of this burst (more swipes in the same burst would otherwise trigger it again).
    if r.zcount(alerts_key, fifth_ms - WINDOW_MS, fifth_ms + WINDOW_MS) > 0:
        return []
    r.zadd(alerts_key, {str(fifth_ms): fifth_ms})
    r.expire(alerts_key, KEY_TTL_SECS)

    return [{
        "pattern": "card_testing",
        "card_id": card,
        "txn_ids": txn_ids,
        "event_ms": fifth_ms,  # main.py turns this into the event_time string for /alert
    }]
