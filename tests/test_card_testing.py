"""Offline test of pattern 2 (no Docker needed): made-up swipes and an in-memory stand-in for Redis.

Run from the repo folder:  python3 tests/test_card_testing.py
"""
import ast, sys
from datetime import datetime, timezone
import os
CONSUMER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "consumer")
sys.path.insert(0, CONSUMER)
import card_testing as ct

class FakeRedis:
    """Implements only the sorted-set commands card_testing.py uses."""
    def __init__(self): self.z = {}
    def zadd(self, k, mapping): self.z.setdefault(k, {}).update(mapping)
    def expire(self, k, s): pass
    def zrangebyscore(self, k, lo, hi, withscores=False):
        items = sorted(((m, s) for m, s in self.z.get(k, {}).items() if lo <= s <= hi), key=lambda x: (x[1], x[0]))
        return [(m.encode(), float(s)) for m, s in items]
    def zcount(self, k, lo, hi): return sum(lo <= s <= hi for s in self.z.get(k, {}).values())
    def pipeline(self): return FakePipe(self)

class FakePipe:
    def __init__(self, r): self.r, self.calls = r, []
    def __getattr__(self, name): return lambda *a, **kw: self.calls.append((name, a, kw))
    def execute(self): return [getattr(self.r, n)(*a, **kw) for n, a, kw in self.calls]

# Pull to_ms / to_event_time out of main.py without importing quixstreams
src = open(os.path.join(CONSUMER, "main.py")).read()
fns = [n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name in ("to_ms", "to_event_time")]
ns = {"datetime": datetime, "timezone": timezone}
exec(compile(ast.Module(body=fns, type_ignores=[]), "main", "exec"), ns)
to_ms, to_event_time = ns["to_ms"], ns["to_event_time"]

MIN = 60_000
BASE = to_ms("2030-01-08T09:00:00.000Z")
n = 0
def swipe(card, minute, amount=1.00):
    global n; n += 1
    return {"card_id": card, "txn_id": f"tx{n}", "amount": amount}, BASE + int(minute * MIN)

def run(r, swipes):
    return [a for s, ms in swipes for a in ct.check_swipe(r, s, ms)]

ok = True
def check(name, cond):
    global ok; ok &= cond; print(("PASS " if cond else "FAIL ") + name)

r = FakeRedis()
a = run(r, [swipe("A", m) for m in (0, 1, 2, 3, 4)])
check("5 tiny swipes in 4 min -> 1 alert", len(a) == 1 and a[0]["event_ms"] == BASE + 4 * MIN and len(a[0]["txn_ids"]) == 5)
check("6th swipe in same burst -> no new alert", run(r, [swipe("A", 5)]) == [])
check("later separate burst on same card -> new alert", len(run(r, [swipe("A", 120 + m) for m in range(5)])) == 1)

r = FakeRedis()
check("transit: tiny fare every 30 min all day -> none", run(r, [swipe("T", m) for m in range(0, 1440, 30)]) == [])
check("4 within 10 min + 1 at 11 min -> none", run(r, [swipe("B", m) for m in (0, 2, 4, 6, 11)]) == [])
check("exactly 10 min apart counts -> alert", len(run(r, [swipe("C", m) for m in (0, 2, 4, 6, 10)])) == 1)
check("amount 2.00 is not tiny -> none", run(r, [swipe("D", m, 2.00) for m in range(6)]) == [])

r = FakeRedis()
late = [swipe("L", m) for m in (0, 1, 3, 4)] + [swipe("L", 2)]   # the minute-2 probe arrives last
a = run(r, late)
check("late probe completes burst -> alert at 5th by event time (min 4)", len(a) == 1 and a[0]["event_ms"] == BASE + 4 * MIN)

r = FakeRedis()
check("cards kept separate (3 + 3) -> none", run(r, [swipe(c, m) for m in range(3) for c in ("X", "Y")]) == [])

t = "2030-01-08T09:14:01.077Z"
check("event_time round trip", to_event_time(to_ms(t)) == t and to_event_time(to_ms("2030-01-08T09:14:01.000Z")) == "2030-01-08T09:14:01.000Z")
print("ALL PASSED" if ok else "SOME FAILED")
