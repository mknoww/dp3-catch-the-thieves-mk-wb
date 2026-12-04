"""
Detector consumer: reads the swipes topic, skips duplicates, runs the fraud detectors and
writes alerts to the fraud-alerts topic.

Two copies of this script run (consumer-1 and consumer-2 in docker-compose.yml). They share
one consumer group, so Kafka gives each one its own partition of swipes.

Poll loop adapted from ds3022 06_kafka/bluesky/bluesky-consumer.py and
06_kafka/partitions/consume.py (on_assign logging).

End of round: the producer writes EOS to EVERY partition. When this consumer reads EOS on a
partition, it has already read every swipe on that partition (Kafka keeps order within a
partition). It then runs the end-of-round checks and writes a DONE marker for that partition
to fraud-alerts, after its last alert. The sender submits once it has a DONE for every partition.
"""

import json
import os
import threading
import time
from datetime import datetime, timezone

import redis
from quixstreams import Application
from quixstreams.models import TopicConfig

import card_testing  # pattern 2
import impossible_travel  # pattern 1
import cash_out  # pattern 3 (extra credit)

KAFKA_BROKER = os.environ["KAFKA_BROKER"]      # set in docker-compose.yml, e.g. redpanda:9092
REDIS_HOST = os.environ["REDIS_HOST"]
REDIS_PORT = int(os.environ["REDIS_PORT"])
NUM_PARTITIONS = int(os.environ.get("NUM_PARTITIONS", "2"))  # must match the producer
CONSUMER_NAME = os.environ.get("CONSUMER_NAME", "consumer")  # e.g. consumer-1, used in logs

SWIPES_TOPIC = "swipes"
ALERTS_TOPIC = "fraud-alerts"
TOPIC_RETENTION_MS = 1 * 60 * 60 * 1000  # 1 hour, same as the producer
DEDUP_TTL_SECS = 300   # duplicates arrive within 5 simulated seconds (well under 1 real second)
REPORT_EVERY = 10      # seconds between metrics log lines
REDIS_RETRIES = 5      # tries per message while Redis is unreachable, before giving up and restarting
ROUND_KEY = "round:current"  # Redis copy of the round_id, so a restarted consumer still knows it
ROUND_KEY_TTL_SECS = 60 * 60

# Running totals. Only the main loop writes them; the reporter thread only reads them.
stats = {"consumed": 0, "swipes": 0, "notes": 0, "duplicates": 0, "alerts": 0, "errors": 0}

# Set from the BOS message. Every alert must carry the round_id.
round_info = {"round_id": None}


# ---------- Logging (same style as the producer) ----------

os.makedirs("logs", exist_ok=True)
LOG_FILE = f"logs/{CONSUMER_NAME}-{datetime.now().strftime('%Y%m%d-%H%M%S')}.log"
log_lock = threading.Lock()


def log(msg):
    """Print a timestamped line to stdout (docker compose logs) and append it to LOG_FILE."""
    line = f"{datetime.now().strftime('%H:%M:%S')} [{CONSUMER_NAME}] {msg}"
    with log_lock:
        print(line, flush=True)
        with open(LOG_FILE, "a") as f:
            f.write(line + "\n")


def reporter():
    """Log running totals every REPORT_EVERY seconds (the metrics log for the Canvas answers)."""
    while True:
        time.sleep(REPORT_EVERY)
        log(" ".join(f"{k}={v}" for k, v in stats.items()))


# ---------- Duplicates ----------

def is_duplicate(r, txn_id):
    """True if this txn_id was already seen. SET NX only succeeds the first time a key is set."""
    first_time = r.set(f"seen:{txn_id}", 1, nx=True, ex=DEDUP_TTL_SECS)
    return not first_time


# ---------- Event time ----------

def to_ms(event_time):
    """'2030-01-08T09:14:01.077Z' -> milliseconds since 1970 (easy to compare and subtract)."""
    dt = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
    return int(dt.timestamp() * 1000)


def to_event_time(ms):
    """Milliseconds -> '2030-01-08T09:14:01.077Z', the same format the stream uses."""
    dt = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


# ---------- Detectors ----------

def handle_swipe(r, swipe):
    """Run every detector on one swipe. Returns a list of alerts (dicts in the /alert format)."""
    event_ms = to_ms(swipe["event_time"])
    alerts = []
    alerts += impossible_travel.check_swipe(r, swipe, event_ms)  # pattern 1
    alerts += card_testing.check_swipe(r, swipe, event_ms)       # pattern 2
    alerts += cash_out.check_swipe(r, swipe, event_ms)           # pattern 3: after pattern 2, which stores the tiny swipes it reads

    # Detectors report times in ms; the grader wants the event_time string.
    for alert in alerts:
        alert["event_time"] = to_event_time(alert.pop("event_ms"))
    return alerts


def handle_note(r, note):
    """Store a cardholder note (pattern 1, optional). Notes never produce alerts themselves."""
    pass


def check_at_eos(r):
    """Evaluate anything still pending at the end of the round. Returns a list of alerts."""
    return []


# ---------- Writing to fraud-alerts ----------

def current_round(r):
    """The round_id from BOS. After a restart mid-round BOS was already read, so use Redis's copy."""
    if round_info["round_id"] is None:
        saved = r.get(ROUND_KEY)
        round_info["round_id"] = saved.decode() if saved else None
    return round_info["round_id"]


def send_alerts(r, producer, alerts):
    """Write alerts to fraud-alerts. Each value is exactly the body the sender POSTs to /alert."""
    for alert in alerts:
        alert["round_id"] = current_round(r)
        producer.produce(
            topic=ALERTS_TOPIC,
            key=alert.get("card_id") or alert.get("merchant_id"),
            value=json.dumps(alert),
        )
        stats["alerts"] += 1


def finish_partition(r, producer, partition, eos):
    """Called when EOS is read on one partition: final checks, then a DONE marker."""
    send_alerts(r, producer, check_at_eos(r))

    # The DONE marker goes after this consumer's last alert. fraud-alerts has one partition,
    # so the sender reads every one of these alerts before it reads the marker.
    done = {
        "type": "DONE",
        "partition": partition,
        "consumer": CONSUMER_NAME,
        "round_id": current_round(r),
        "events_received": eos.get("events_received"),  # added by the producer, needed for /submit
        "student_id": eos.get("student_id"),            # added by the producer, needed for /submit
    }
    producer.produce(topic=ALERTS_TOPIC, value=json.dumps(done))
    producer.flush(timeout=10)

    log(f"EOS on partition {partition}: DONE marker sent. Final totals: "
        + " ".join(f"{k}={v}" for k, v in stats.items()))


# ---------- Main loop ----------

def process_message(r, producer, msg):
    """Handle one message from swipes: a swipe, a cardholder note, BOS or EOS."""
    value = json.loads(msg.value())
    msg_type = value["type"]

    if msg_type == "swipe":
        if is_duplicate(r, value["txn_id"]):
            stats["duplicates"] += 1
        else:
            stats["swipes"] += 1
            send_alerts(r, producer, handle_swipe(r, value))

    elif msg_type == "cardholder_note":
        stats["notes"] += 1
        handle_note(r, value)

    elif msg_type == "BOS":
        round_info["round_id"] = value["round_id"]
        r.set(ROUND_KEY, value["round_id"], ex=ROUND_KEY_TTL_SECS)
        log(f"BOS on partition {msg.partition()}: round {value['round_id']}")

    elif msg_type == "EOS":
        finish_partition(r, producer, msg.partition(), value)
        # Keep running: if this consumer also owns the other partition (for example
        # after a rebalance), it still needs to reach EOS there too.


def handle_message(r, producer, msg):
    """
    process_message with error handling, so one problem can't stop the whole round:
      - Redis unreachable: wait and retry the same message; after REDIS_RETRIES, exit
        (docker-compose.yml restarts the container, which resumes from the last committed offset)
      - anything else (bad JSON, a missing field, a bug in a detector): log it, skip this message
    """
    stats["consumed"] += 1
    for attempt in range(1, REDIS_RETRIES + 1):
        try:
            process_message(r, producer, msg)
            return
        except redis.exceptions.ConnectionError as e:
            log(f"Redis unreachable (try {attempt}/{REDIS_RETRIES}): {e}")
            time.sleep(attempt)
        except Exception as e:
            stats["errors"] += 1
            log(f"ERROR skipping message at partition {msg.partition()} offset {msg.offset()}: "
                f"{type(e).__name__}: {e}")
            return
    raise RuntimeError("Redis still unreachable, exiting so Docker restarts this consumer")


def on_assign(consumer, partitions):
    """Shows which partition(s) this consumer owns (from ds3022 06_kafka/partitions/consume.py)."""
    log(f"ASSIGNED partitions {sorted(p.partition for p in partitions)}")


def run():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT)

    app = Application(
        broker_address=KAFKA_BROKER,
        consumer_group="fraud-detectors",
        auto_offset_reset="earliest",  # a new group starts from the beginning of the topic
    )
    # Declaring both topics here means whichever service starts first creates them with the
    # right settings (otherwise the broker could auto-create swipes with only 1 partition).
    app.topic(
        name=SWIPES_TOPIC,
        config=TopicConfig(num_partitions=NUM_PARTITIONS, replication_factor=1,
                           extra_config={"retention.ms": str(TOPIC_RETENTION_MS)}),
    )
    app.topic(
        name=ALERTS_TOPIC,
        config=TopicConfig(num_partitions=1, replication_factor=1,  # 1 partition keeps alerts and DONE markers in order
                           extra_config={"retention.ms": str(TOPIC_RETENTION_MS)}),
    )

    threading.Thread(target=reporter, daemon=True).start()

    with app.get_producer() as producer, app.get_consumer() as consumer:
        consumer.subscribe([SWIPES_TOPIC], on_assign=on_assign)
        log("waiting for messages")

        while True:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error() is not None:
                # Usually temporary (as in ds3022 06_kafka/partitions/consume.py): log it and keep polling
                stats["errors"] += 1
                log(f"Kafka error: {msg.error()}")
                continue

            handle_message(r, producer, msg)
            consumer.store_offsets(msg)

if __name__ == "__main__":
    run()
