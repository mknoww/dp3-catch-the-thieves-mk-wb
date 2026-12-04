"""Offline test of pattern 3 (no Docker needed): made-up swipes and an in-memory stand-in for Redis.

Run from the repo folder:  python3 tests/test_cash_out.py
Each swipe goes through pattern 2 first, then pattern 3, the same order as consumer/main.py.
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "consumer"))
sys.path.insert(0, HERE)
import card_testing
import cash_out
from fake_redis import FakeRedis

MIN = 60_000
BASE = 1_893_000_000_000
n = 0


def swipe(card, minute, amount, category="retail"):
    global n
    n += 1
    return {"card_id": card, "txn_id": f"tx{n}", "amount": amount, "category": category}, BASE + int(minute * MIN)


def run(r, swipes, pattern="test_then_cashout"):
    alerts = []
    for s, ms in swipes:
        alerts += card_testing.check_swipe(r, s, ms)
        alerts += cash_out.check_swipe(r, s, ms)
    return [a for a in alerts if a["pattern"] == pattern]


ok = True
def check(name, cond):
    global ok
    ok &= cond
    print(("PASS " if cond else "FAIL ") + name)


r = FakeRedis()
s = [swipe("A", 0, 1.00), swipe("A", 5, 899.0, "electronics")]
a = run(r, s)
check("1 probe then $899 electronics 5 min later -> alert on the purchase",
      len(a) == 1 and a[0]["txn_ids"] == [s[1][0]["txn_id"]] and a[0]["event_ms"] == s[1][1])

r = FakeRedis()
check("2 probes then a $500 gift card -> alert",
      len(run(r, [swipe("B", 0, 0.50), swipe("B", 3, 1.25), swipe("B", 10, 500.0, "gift_card")])) == 1)

r = FakeRedis()
check("big electronics purchase with no probe -> none", run(r, [swipe("C", 0, 1200.0, "electronics")]) == [])

r = FakeRedis()
check("probe then $499.99 electronics -> none (under $500)",
      run(r, [swipe("D", 0, 1.00), swipe("D", 5, 499.99, "electronics")]) == [])

r = FakeRedis()
check("probe then $900 groceries -> none (wrong category)",
      run(r, [swipe("E", 0, 1.00), swipe("E", 5, 900.0, "grocery")]) == [])

r = FakeRedis()
check("probe 20 min before the purchase -> none (outside 15 min)",
      run(r, [swipe("F", 0, 1.00), swipe("F", 20, 900.0, "electronics")]) == [])

r = FakeRedis()
check("3 probes then a purchase -> none (that's not 1 or 2)",
      run(r, [swipe("G", 0, 1.00), swipe("G", 1, 1.00), swipe("G", 2, 1.00), swipe("G", 5, 900.0, "electronics")]) == [])

r = FakeRedis()
burst = [swipe("H", m, 1.00) for m in range(6)] + [swipe("H", 8, 900.0, "electronics")]
check("card-testing burst then a purchase -> pattern 2 alert only",
      run(r, burst) == [] and len(run(FakeRedis(), burst, "card_testing")) == 1)

r = FakeRedis()
big, probe = swipe("I", 5, 750.0, "electronics"), swipe("I", 0, 1.00)
a = run(r, [big, probe])  # the purchase arrives first, its probe arrives late
check("purchase arrives before its probe -> alert when the probe arrives",
      len(a) == 1 and a[0]["txn_ids"] == [big[0]["txn_id"]] and a[0]["event_ms"] == big[1])

r = FakeRedis()
check("probe AFTER the purchase (by event time) -> none",
      run(r, [swipe("J", 0, 900.0, "electronics"), swipe("J", 2, 1.00)]) == [])

r = FakeRedis()
s = [swipe("K", 0, 1.00), swipe("K", 5, 900.0, "electronics")]
first = run(r, s)
again = run(r, [swipe("K", 1, 1.50)])  # a second, late probe for the same purchase
check("same purchase is never reported twice", len(first) == 1 and again == [])

print("ALL PASSED" if ok else "SOME FAILED")
