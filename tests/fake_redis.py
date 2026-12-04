"""In-memory stand-in for the few Redis commands the detectors use, so tests run without Redis."""


def _bound(x, low):
    """Parse a Redis score bound: a number, '(number' (exclusive), '-inf' or '+inf'."""
    if isinstance(x, str):
        if x == "-inf":
            return float("-inf"), False
        if x == "+inf":
            return float("inf"), False
        if x.startswith("("):
            return float(x[1:]), True
    return float(x), False


class FakeRedis:
    def __init__(self):
        self.z = {}        # sorted sets: key -> {member: score}
        self.strings = {}  # plain keys

    def set(self, key, value, nx=False, ex=None):
        if nx and key in self.strings:
            return None
        self.strings[key] = value
        return True

    def get(self, key):
        value = self.strings.get(key)
        return None if value is None else str(value).encode()

    def expire(self, key, secs):
        pass

    def zadd(self, key, mapping):
        self.z.setdefault(key, {}).update(mapping)

    def _range(self, key, lo, hi):
        (lo, lo_ex), (hi, hi_ex) = _bound(lo, True), _bound(hi, False)
        items = [(m, s) for m, s in self.z.get(key, {}).items()
                 if (s > lo if lo_ex else s >= lo) and (s < hi if hi_ex else s <= hi)]
        return sorted(items, key=lambda x: (x[1], x[0]))

    @staticmethod
    def _out(items, start, num, withscores):
        if start is not None:
            items = items[start:start + num]
        return [(m.encode(), float(s)) for m, s in items] if withscores else [m.encode() for m, _ in items]

    def zrangebyscore(self, key, lo, hi, start=None, num=None, withscores=False):
        return self._out(self._range(key, lo, hi), start, num, withscores)

    def zrevrangebyscore(self, key, hi, lo, start=None, num=None, withscores=False):
        return self._out(self._range(key, lo, hi)[::-1], start, num, withscores)

    def zcount(self, key, lo, hi):
        return len(self._range(key, lo, hi))

    def pipeline(self):
        return FakePipeline(self)


class FakePipeline:
    """Queues commands and runs them all on execute(), like a Redis pipeline."""
    def __init__(self, r):
        self.r, self.calls = r, []

    def __getattr__(self, name):
        return lambda *a, **kw: self.calls.append((name, a, kw))

    def execute(self):
        return [getattr(self.r, name)(*a, **kw) for name, a, kw in self.calls]
