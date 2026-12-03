"""Offline test of pattern 1 (no Docker needed): made-up swipes and an in-memory stand-in for Redis.

Run from the repo folder:  python3 tests/test_impossible_travel.py
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "consumer"))
sys.path.insert(0, HERE)
import impossible_travel as it
from fake_redis import FakeRedis

CVILLE = (38.0293, -78.4767)    # Charlottesville
CVILLE2 = (38.0336, -78.5080)   # ~3 km away
PHOENIX = (33.4484, -112.0740)  # ~3,000 km away
MIN = 60_000
BASE = 1_893_000_000_000        # some event time in ms
n = 0


def swipe(card, minute, place, channel="in_person"):
    global n
    n += 1
    return ({"card_id": card, "txn_id": f"tx{n}", "channel": channel, "lat": place[0], "lon": place[1]},
            BASE + int(minute * MIN))


def run(r, swipes):
    return [a for s, ms in swipes for a in it.check_swipe(r, s, ms)]


ok = True
def check(name, cond):
    global ok
    ok &= cond
    print(("PASS " if cond else "FAIL ") + name)


check("haversine: 1 degree of latitude is ~111.2 km", abs(it.haversine_km(0, 0, 1, 0) - 111.19) < 0.01)

r = FakeRedis()
s = [swipe("A", 0, CVILLE), swipe("A", 60, PHOENIX)]
a = run(r, s)
check("Charlottesville then Phoenix 1 h later -> alert on the Phoenix swipe",
      len(a) == 1 and a[0]["txn_ids"] == [s[1][0]["txn_id"]] and a[0]["event_ms"] == s[1][1])

r = FakeRedis()
check("Charlottesville then Phoenix 5 h later (a flight) -> none",
      run(r, [swipe("B", 0, CVILLE), swipe("B", 300, PHOENIX)]) == [])

r = FakeRedis()
check("online swipe in Phoenix between local swipes -> ignored",
      run(r, [swipe("C", 0, CVILLE), swipe("C", 10, PHOENIX, "online"), swipe("C", 20, CVILLE2)]) == [])

r = FakeRedis()
check("two local swipes 5 min apart -> none", run(r, [swipe("D", 0, CVILLE), swipe("D", 5, CVILLE2)]) == [])

r = FakeRedis()
check("same time, different places -> exactly 1 alert",
      len(run(r, [swipe("E", 0, CVILLE), swipe("E", 0, PHOENIX)])) == 1)
r = FakeRedis()
check("same time, same place -> none", run(r, [swipe("E2", 0, CVILLE), swipe("E2", 0, CVILLE)]) == [])

r = FakeRedis()
first, home = swipe("F", 0, CVILLE), swipe("F", 120, CVILLE)
late_phx = swipe("F", 60, PHOENIX)  # arrives last, but happened in between
a = run(r, [first, home, late_phx])
check("late Phoenix swipe slotted in between -> alerts on Phoenix AND on the next home swipe",
      sorted(x["txn_ids"][0] for x in a) == sorted([late_phx[0]["txn_id"], home[0]["txn_id"]]))

r = FakeRedis()
a1 = run(r, [swipe("G", 0, CVILLE), swipe("G", 60, PHOENIX)])
a2 = run(r, [swipe("G", 59, CVILLE2)])  # late swipe makes the Phoenix swipe impossible again
check("the same swipe is never reported twice", len(a1) == 1 and a2 == [])

r = FakeRedis()
check("different cards are kept apart",
      run(r, [swipe("H", 0, CVILLE), swipe("I", 10, PHOENIX)]) == [])

print("ALL PASSED" if ok else "SOME FAILED")
