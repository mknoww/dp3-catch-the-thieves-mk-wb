"""
Pattern 3: test then cash-out (optional extra credit). Alert on a large electronics or
gift-card purchase ($500+) that comes within ~15 minutes after 1 or 2 tiny (< $2.00) swipes
on the same card.

This reuses pattern 2's record of each card's tiny swipes (ct:tiny:<card_id>, a Redis sorted
set scored by event_time, written by card_testing.py), as the README suggests. So in
main.handle_swipe, card_testing must run BEFORE this module.

Arrival order: the large purchase can arrive before its probes. So the check runs from both
sides, and nothing has to wait for a timer:
  - a large purchase arrives: count the tiny swipes in the 15 minutes before it. If there are
    1 or 2, alert now. If there are none, remember it as "pending" in case a probe arrives late.
  - a tiny swipe arrives: look for pending large purchases on that card in the 15 minutes
    after it, and re-check each one.
A pending purchase whose probe never arrives is never alerted on, so there is nothing to flush
at EOS.

Redis keys:
  ct:tiny:<card_id>      sorted set  (owned by card_testing.py) tiny swipes, score = event_time ms
  co:pending:<card_id>   sorted set  member = txn_id, score = event_time ms of large purchases
  co:alerted:<txn_id>    string      set once, so the same purchase is never reported twice
"""

TINY_AMOUNT = 2.00                         # same definition of "tiny" as pattern 2
CASHOUT_AMOUNT = 500.00
CASHOUT_CATEGORIES = ("electronics", "gift_card")
WINDOW_MS = 15 * 60 * 1000                 # "within about 15 minutes" of the last probe; tune in practice
MIN_PROBES, MAX_PROBES = 1, 2              # 3+ tiny swipes is card testing (pattern 2), not this
KEY_TTL_SECS = 30 * 60                     # real seconds; covers a whole round, like the other patterns


def is_cashout(swipe):
    return swipe["amount"] >= CASHOUT_AMOUNT and swipe["category"] in CASHOUT_CATEGORIES


def probes_before(r, card, cashout_ms):
    """Number of tiny swipes on this card in the 15 minutes before the purchase.
    '(' makes the end exclusive: a probe must come before the purchase, not at the same time."""
    return r.zcount(f"ct:tiny:{card}", cashout_ms - WINDOW_MS, f"({cashout_ms}")


def check_swipe(r, swipe, event_ms):
    """Run pattern 3 on one swipe. Returns a list of alerts."""
    card = swipe["card_id"]

    if is_cashout(swipe):
        if MIN_PROBES <= probes_before(r, card, event_ms) <= MAX_PROBES:
            return make_alert(r, card, swipe["txn_id"], event_ms)
        # No probe yet (or too many). Keep it in case a probe arrives late.
        key = f"co:pending:{card}"
        r.zadd(key, {swipe["txn_id"]: event_ms})
        r.expire(key, KEY_TTL_SECS)
        return []

    if swipe["amount"] < TINY_AMOUNT:
        # A probe: does it complete a large purchase we saw earlier (in arrival order)?
        pending = r.zrangebyscore(f"co:pending:{card}", f"({event_ms}", event_ms + WINDOW_MS,
                                  withscores=True)
        alerts = []
        for txn, ms in pending:
            if MIN_PROBES <= probes_before(r, card, int(ms)) <= MAX_PROBES:
                alerts += make_alert(r, card, txn.decode(), int(ms))
        return alerts

    return []


def make_alert(r, card, txn_id, event_ms):
    """Alert on the large purchase, once per purchase."""
    if not r.set(f"co:alerted:{txn_id}", 1, nx=True, ex=KEY_TTL_SECS):
        return []
    return [{
        "pattern": "test_then_cashout",
        "card_id": card,
        "txn_ids": [txn_id],
        "event_ms": event_ms,  # main.py turns this into the event_time string for /alert
    }]
