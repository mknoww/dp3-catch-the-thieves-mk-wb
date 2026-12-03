"""Offline test of the sender's DONE/submit logic (no Docker, Kafka or grader needed).

Run from the repo folder:  python3 tests/test_sender.py
It replaces quixstreams and the HTTP session with stand-ins and records what would be POSTed.
"""
import os
import sys
import tempfile
import types

HERE = os.path.dirname(os.path.abspath(__file__))
SENDER = os.path.join(HERE, "..", "sender")

# Stand-in modules so main.py imports without quixstreams or httpx installed
quix = types.ModuleType("quixstreams"); quix.Application = object
models = types.ModuleType("quixstreams.models"); models.TopicConfig = object
httpx = types.ModuleType("httpx")
class HTTPError(Exception): pass
class Client:
    def __init__(self): self.headers = {}
httpx.HTTPError, httpx.Client = HTTPError, Client
sys.modules.update({"quixstreams": quix, "quixstreams.models": models, "httpx": httpx})

os.environ.update({"KAFKA_BROKER": "x", "WS_TOKEN": "fake-token", "NUM_PARTITIONS": "2"})
os.chdir(tempfile.mkdtemp())  # logs/ goes to a temp folder
sys.path.insert(0, SENDER)
import main as sender

posts = []
class Reply:
    def __init__(self, code, body): self.status_code, self._body, self.text = code, body, str(body)
    def json(self): return self._body
def fake_post(url, json, timeout):
    posts.append((url.replace(sender.GRADER, ""), json))
    if url.endswith("/alert"):
        return Reply(200, {"accepted": 1, "duplicates": 0})
    return Reply(200, {"status": "received"})
sender.session.post = fake_post

ok = True
def check(name, cond):
    global ok; ok &= cond; print(("PASS " if cond else "FAIL ") + name)

def done(p, rnd="R1"):
    return {"type": "DONE", "partition": p, "consumer": f"consumer-{p+1}", "round_id": rnd,
            "events_received": 201080, "student_id": "abc1de"}

sender.send_alert({"round_id": "R1", "pattern": "card_testing", "card_id": "C-1", "event_time": "t"})
check("alert is POSTed to /alert", posts[-1][0] == "/alert" and sender.stats["accepted"] == 1)

check("first DONE does not submit yet", sender.record_done(done(0)) is False)
check("second partition's DONE completes the round", sender.record_done(done(1)) is True)
sender.submit("R1", "all partitions done")
submits = [b for path, b in posts if path == "/submit"]
check("one /submit with student_id, round_id, events_received",
      submits == [{"student_id": "abc1de", "round_id": "R1", "events_received": 201080}])

sender.record_done(done(1))          # e.g. a consumer took over both partitions and re-sent DONE
sender.submit("R1", "again")
check("never submits the same round twice", len([p for p, _ in posts if p == "/submit"]) == 1)

sender.record_done(done(0, "R2"))    # partition 1 never finishes
sender.first_done_at["R2"] -= sender.SUBMIT_FALLBACK_SECS + 1   # pretend 46 s have passed
sender.check_fallback()
check("fallback submits after 45 s with only one DONE", posts[-1] == ("/submit", {"student_id": "abc1de", "round_id": "R2", "events_received": 201080}))

check("token is never written to the log", "fake-token" not in open(sender.LOG_FILE).read())
print("ALL PASSED" if ok else "SOME FAILED")
