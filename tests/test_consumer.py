"""Offline test of the consumer's error handling (no Docker, Kafka or Redis needed).

Run from the repo folder:  python3 tests/test_consumer.py
"""
import json
import os
import sys
import tempfile
import types

HERE = os.path.dirname(os.path.abspath(__file__))
CONSUMER = os.path.join(HERE, "..", "consumer")

# Stand-in modules so main.py imports without quixstreams or redis installed
quix = types.ModuleType("quixstreams"); quix.Application = object
models = types.ModuleType("quixstreams.models"); models.TopicConfig = object
redis_mod = types.ModuleType("redis")
redis_mod.exceptions = types.SimpleNamespace(ConnectionError=type("ConnectionError", (Exception,), {}))
redis_mod.Redis = object
sys.modules.update({"quixstreams": quix, "quixstreams.models": models, "redis": redis_mod})

os.environ.update({"KAFKA_BROKER": "x", "REDIS_HOST": "x", "REDIS_PORT": "6379", "CONSUMER_NAME": "test"})
os.chdir(tempfile.mkdtemp())  # logs/ goes to a temp folder
sys.path.insert(0, CONSUMER)
sys.path.insert(0, HERE)
import main as consumer
from fake_redis import FakeRedis
consumer.time.sleep = lambda s: None  # don't actually wait between retries


class Msg:
    """Looks enough like a Kafka message for handle_message."""
    def __init__(self, value, partition=0, offset=0):
        self._value = value.encode() if isinstance(value, str) else json.dumps(value).encode()
        self._partition, self._offset = partition, offset
    def value(self): return self._value
    def partition(self): return self._partition
    def offset(self): return self._offset


class Producer:
    def __init__(self): self.sent = []
    def produce(self, topic, value, key=None): self.sent.append(json.loads(value))
    def flush(self, timeout=None): pass


ok = True
def check(name, cond):
    global ok
    ok &= cond
    print(("PASS " if cond else "FAIL ") + name)


r, producer = FakeRedis(), Producer()
consumer.handle_message(r, producer, Msg("not json {"))
check("bad JSON is logged and skipped, not a crash", consumer.stats["errors"] == 1)

consumer.handle_message(r, producer, Msg({"type": "swipe"}))  # no txn_id
check("swipe missing a field is skipped", consumer.stats["errors"] == 2)

consumer.handle_message(r, producer, Msg({"type": "BOS", "round_id": "R9"}))
check("BOS saves the round_id in Redis too", r.strings.get("round:current") == "R9")

consumer.round_info["round_id"] = None  # pretend the consumer restarted after BOS
check("after a restart the round_id comes back from Redis", consumer.current_round(r) == "R9")


class FlakyRedis(FakeRedis):
    """Fails the first 2 calls, as if Redis were restarting."""
    def __init__(self):
        super().__init__(); self.fails = 2
    def set(self, *a, **kw):
        if self.fails:
            self.fails -= 1
            raise redis_mod.exceptions.ConnectionError("connection refused")
        return super().set(*a, **kw)

flaky = FlakyRedis()
before = consumer.stats["swipes"]
consumer.handle_message(flaky, producer, Msg({"type": "swipe", "txn_id": "T1", "card_id": "C1", "amount": 50.0,
                                             "channel": "online", "event_time": "2030-01-08T09:00:00.000Z"}))
check("Redis down briefly: message retried and processed", consumer.stats["swipes"] == before + 1)

class DeadRedis(FakeRedis):
    def set(self, *a, **kw): raise redis_mod.exceptions.ConnectionError("connection refused")
try:
    consumer.handle_message(DeadRedis(), producer, Msg({"type": "swipe", "txn_id": "T2"}))
    check("Redis down for good: consumer exits so Docker restarts it", False)
except RuntimeError:
    check("Redis down for good: consumer exits so Docker restarts it", True)

consumer.handle_message(r, producer, Msg({"type": "EOS", "events_received": 5, "student_id": "abc1de"}, partition=1))
done = producer.sent[-1]
check("EOS sends a DONE marker with partition, round_id, events_received and student_id",
      done == {"type": "DONE", "partition": 1, "consumer": "test", "round_id": "R9",
               "events_received": 5, "student_id": "abc1de"})

print("ALL PASSED" if ok else "SOME FAILED")
