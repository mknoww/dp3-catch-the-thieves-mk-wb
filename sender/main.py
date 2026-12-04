"""
Alert sender and submitter: reads fraud-alerts, POSTs each alert to the grader as soon as it
arrives, and POSTs /submit once every partition has finished.

fraud-alerts holds two kinds of messages, written by the detector consumers:
  - alerts: the exact JSON body for POST /alert
  - DONE markers: {"type": "DONE", "partition": ..., "round_id": ..., "events_received": ..., "student_id": ...}
    Each detector writes one after its last alert for a partition, when it reads EOS there.
    fraud-alerts has one partition, so every alert before a DONE marker has already been read.

When there is a DONE marker for every partition of swipes, the sender submits.
Fallback: if not all DONE markers arrive within SUBMIT_FALLBACK_SECS of the first one, submit
anyway. A late or partial submit is better than none (the 60-second deadline is worth points).

Poll loop adapted from ds3022 06_kafka/bluesky/bluesky-consumer.py.
HTTP session and retry code taken from the project README ("Use one HTTP session and retry on failure").
"""

import json
import os
import threading
import time
from datetime import datetime

import httpx
from quixstreams import Application
from quixstreams.models import TopicConfig

KAFKA_BROKER = os.environ["KAFKA_BROKER"]
GRADER = os.environ.get("GRADER_URL", "http://8zbjmo41-data.pods.uvarc.io")
NUM_PARTITIONS = int(os.environ.get("NUM_PARTITIONS", "2"))  # partitions of swipes = DONE markers to wait for

ALERTS_TOPIC = "fraud-alerts"
TOPIC_RETENTION_MS = 1 * 60 * 60 * 1000  # 1 hour, same as the other topics
SUBMIT_FALLBACK_SECS = 45  # after the first DONE marker; leaves ~15 s of the 60 s deadline spare
REPORT_EVERY = 10          # seconds between metrics log lines

# Running totals (only the main loop writes them)
stats = {"alerts_read": 0, "alerts_sent": 0, "accepted": 0, "duplicates": 0, "rejected": 0, "errors": 0}

# Per round: which partitions are DONE, when the first DONE arrived, and the DONE message itself
done_partitions = {}   # round_id -> set of partitions
first_done_at = {}     # round_id -> time.time() of the first DONE marker
done_info = {}         # round_id -> a DONE message (has events_received and student_id)
submitted = set()      # round_ids already submitted: never submit twice (production allows one)


# ---------- Logging (same style as the producer) ----------

os.makedirs("logs", exist_ok=True)
LOG_FILE = f"logs/sender-{datetime.now().strftime('%Y%m%d-%H%M%S')}.log"
log_lock = threading.Lock()


def log(msg):
    """Print a timestamped line to stdout (docker compose logs) and append it to LOG_FILE."""
    line = f"{datetime.now().strftime('%H:%M:%S')} [sender] {msg}"
    with log_lock:
        print(line, flush=True)
        with open(LOG_FILE, "a") as f:
            f.write(line + "\n")


def reporter():
    """Log running totals every REPORT_EVERY seconds."""
    while True:
        time.sleep(REPORT_EVERY)
        log(" ".join(f"{k}={v}" for k, v in stats.items()))


# ---------- Grader HTTP (from the README) ----------

session = httpx.Client()  # one session for the whole run: reused connections are much faster
session.headers["Authorization"] = f"Bearer {os.environ['WS_TOKEN']}"  # never print or log the token


def post(path, body, tries=5):
    """POST JSON to /alert or /submit, retrying on connection errors, timeouts and 5xx."""
    for i in range(tries):
        try:
            r = session.post(GRADER + path, json=body, timeout=10)
            if r.status_code < 500:
                return r  # 200, or a 4xx to read and log
            log(f"{path} got HTTP {r.status_code}, retrying")
        except httpx.HTTPError as e:
            log(f"{path} failed: {e}")
        time.sleep(0.5 * (i + 1))
    log(f"{path} failed after {tries} tries")
    return None


# ---------- Alerts ----------

def send_alert(alert):
    """POST one alert and count the grader's reply."""
    stats["alerts_read"] += 1
    r = post("/alert", alert)
    if r is None:
        stats["rejected"] += 1
        return
    if r.status_code == 200:
        reply = r.json()
        stats["alerts_sent"] += 1
        stats["accepted"] += reply.get("accepted", 0)
        stats["duplicates"] += reply.get("duplicates", 0)
    else:
        # 400 bad alert, 404 unknown round, 409 round not started, 429 over the 5,000 limit
        stats["rejected"] += 1
        log(f"/alert rejected (HTTP {r.status_code}): {r.text[:200]} alert={json.dumps(alert)}")


# ---------- DONE markers and /submit ----------

def record_done(done):
    """Remember a DONE marker. Returns True once every partition of that round is DONE."""
    round_id = done["round_id"]
    done_partitions.setdefault(round_id, set()).add(done["partition"])
    first_done_at.setdefault(round_id, time.time())
    done_info[round_id] = done
    log(f"DONE from {done['consumer']} for partition {done['partition']} "
        f"({len(done_partitions[round_id])}/{NUM_PARTITIONS} partitions done)")
    return len(done_partitions[round_id]) >= NUM_PARTITIONS


def submit(round_id, reason):
    """POST /submit once per round, then log the final summary."""
    if round_id in submitted:
        return
    submitted.add(round_id)  # mark first, so a retry loop or a second DONE can't submit again

    done = done_info[round_id]
    body = {
        "student_id": done["student_id"],
        "round_id": round_id,
        "events_received": done["events_received"],
    }
    waited = time.time() - first_done_at[round_id]
    log(f"submitting round {round_id} ({reason}), {waited:.1f}s after the first DONE: {json.dumps(body)}")

    r = post("/submit", body)
    if r is None:
        log("FINAL: /submit failed")
    elif r.status_code == 409:
        log(f"FINAL: /submit got 409 (already submitted, or EOS not sent yet): {r.text[:300]}")
    else:
        # In practice rounds the reply includes secs_after_eos, on_time and the score per pattern
        log(f"FINAL: /submit HTTP {r.status_code}: {r.text}")
    log("FINAL totals: " + " ".join(f"{k}={v}" for k, v in stats.items()))


def check_fallback():
    """Submit any round whose DONE markers have not all arrived within SUBMIT_FALLBACK_SECS."""
    for round_id, started in first_done_at.items():
        if round_id not in submitted and time.time() - started > SUBMIT_FALLBACK_SECS:
            missing = NUM_PARTITIONS - len(done_partitions[round_id])
            submit(round_id, f"fallback: {missing} partition(s) never sent DONE")


# ---------- Main loop ----------

def handle_message(msg):
    """Send an alert or record a DONE marker. A bad message is logged and skipped, not fatal."""
    try:
        value = json.loads(msg.value())
        if value.get("type") == "DONE":
            if record_done(value):
                submit(value["round_id"], "all partitions done")
        else:
            send_alert(value)
    except Exception as e:
        stats["errors"] += 1
        log(f"ERROR skipping message at offset {msg.offset()}: {type(e).__name__}: {e}")


def run():
    app = Application(
        broker_address=KAFKA_BROKER,
        consumer_group="alert-sender",
        auto_offset_reset="earliest",
    )
    # Same settings as the detectors declare, so whichever service starts first creates it correctly
    app.topic(
        name=ALERTS_TOPIC,
        config=TopicConfig(num_partitions=1, replication_factor=1,
                           extra_config={"retention.ms": str(TOPIC_RETENTION_MS)}),
    )

    threading.Thread(target=reporter, daemon=True).start()

    with app.get_consumer() as consumer:
        consumer.subscribe([ALERTS_TOPIC])
        log("waiting for alerts")

        while True:
            msg = consumer.poll(0.5)  # short timeout so the fallback timer is checked often
            check_fallback()
            if msg is None:
                continue
            if msg.error() is not None:
                # Usually temporary (as in ds3022 06_kafka/partitions/consume.py): log it and keep polling
                stats["errors"] += 1
                log(f"Kafka error: {msg.error()}")
                continue

            handle_message(msg)
            consumer.store_offsets(msg)


if __name__ == "__main__":
    run()
