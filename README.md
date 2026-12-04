# DP3: Catch the Thieves

A streaming fraud detector for the DS3022 project. A producer reads a day of simulated card
swipes from the course WebSocket into Kafka (Redpanda). Two detector consumers find fraud
patterns using Redis for state. A sender posts each alert to the grader and submits at the
end of the round.

The assignment itself (rules, message formats, grading) is in the course template:
[uvasds-systems/dp3-catch-the-thieves](https://github.com/uvasds-systems/dp3-catch-the-thieves).

## Patterns detected

| # | Pattern | Code | Status |
|---|---|---|---|
| 1 | Impossible travel | `consumer/impossible_travel.py` | required, implemented (cardholder notes / LLM not used) |
| 2 | Card testing | `consumer/card_testing.py` | required, implemented |
| 3 | Test then cash-out | `consumer/cash_out.py` | extra credit, implemented |
| 4 | Merchant burst | | not implemented |

## How it fits together

```
WebSocket ──► producer ──► [swipes] ──► consumer-1 (partition 0) ──┐
                           2 partitions  consumer-2 (partition 1) ──┼──► [fraud-alerts] ──► sender ──► grader
                                              │                     │      1 partition       /alert, /submit
                                              └────── Redis ────────┘
```

| Service | Folder | What it does |
|---|---|---|
| `producer` | `producer/` | Reads the WebSocket and writes swipes and cardholder notes to `swipes`, keyed by `card_id`. Writes `BOS` and `EOS` to every partition. |
| `consumer-1`, `consumer-2` | `consumer/` | Same code, one partition each. They skip duplicate swipes, run the detectors and write alerts to `fraud-alerts`. When a consumer reads `EOS`, it writes a `DONE` marker for its partition. |
| `sender` | `sender/` | Posts each alert to `/alert` as it arrives. Once there is a `DONE` marker for every partition, it posts `/submit` (once per round). |
| `redpanda`, `console` | | Kafka broker, and a web UI at http://localhost:8080 |
| `redis` | | Detector state. Every key has a TTL. |

## Running it

### Requirements

- Docker with Docker Compose, limited to **2 CPUs and 4 GB of memory** (Docker Desktop: Settings → Resources).
  GitHub Codespaces also works: Docker is preinstalled.
- A stream token from `http://8zbjmo41-data.pods.uvarc.io/token/<your-computing-id>`.

### Practice round

```
export WS_TOKEN=<your-token>
docker compose down -v      # start clean: removes old topics and Redis state
docker compose up
```

That's the only command needed. The stack waits for the next round (rounds start at :00, :20 and :40 past the hour) and runs until `EOS`.

### Environment variables

Settings come from your shell or from the `environment:` blocks in `docker-compose.yml`. No `.env` files are used.

| Variable | Used by | Default | Meaning |
|---|---|---|---|
| `WS_TOKEN` | producer, sender | (required, from your shell) | Stream and grader token. Never commit it. |
| `WS_HOST` | producer | `ws://8zbjmo41-data.pods.uvarc.io` | WebSocket server |
| `WS_ENDPOINT` | producer | `practice` | `practice` or `production` |
| `GRADER_URL` | sender | `http://8zbjmo41-data.pods.uvarc.io` | Grader for `/alert` and `/submit` |
| `NUM_PARTITIONS` | producer, consumers, sender | `2` | Partitions of `swipes`. Run one consumer per partition. |
| `KAFKA_BROKER` | producer, consumers, sender | `redpanda:9092` | Kafka address inside the Docker network |
| `REDIS_HOST`, `REDIS_PORT` | consumers | `redis`, `6379` | Redis address inside the Docker network |
| `CONSUMER_NAME` | consumers | `consumer-1` / `consumer-2` | Name used in log lines and log file names |

To use a different stream server or grader, set the URL in your shell before starting:

```
export WS_HOST=ws://other-server.example
export GRADER_URL=http://other-server.example
docker compose up
```

To change the number of partitions, change `NUM_PARTITIONS` in all three places in `docker-compose.yml`, add or remove consumer services to match, and run `docker compose down -v` so `swipes` is created again.

## Logs

Every service writes to `logs/` (mounted into the containers, so the files survive `docker compose down`). Each service logs running totals every 10 seconds:

| File | Running totals |
|---|---|
| `producer-<endpoint>-<time>.log` | `received` from the WebSocket, `produced` and `delivered` to Kafka |
| `consumer-1-<time>.log`, `consumer-2-<time>.log` | `consumed`, `swipes`, `notes`, `duplicates`, `alerts` written to `fraud-alerts`, `errors` |
| `sender-<time>.log` | `alerts_sent` and the grader's `accepted` / `duplicates` / `rejected` counts, then the `FINAL:` submit reply and totals |

Note: `BOS` and `EOS` are written once per partition, so the producer's `produced` count is 2 × `NUM_PARTITIONS` higher than the number of data messages.

## Tests

The detector and sender logic can be tested without Docker, Kafka or Redis: the tests use an in-memory stand-in for Redis (`tests/fake_redis.py`).

```
for t in impossible_travel card_testing cash_out consumer sender; do python3 tests/test_$t.py | tail -1; done
```

Each test file prints `ALL PASSED` when it succeeds.

## Graded (production) run checklist

You only get one production run, and it must start by the 11:40 pm Eastern round on Wednesday, December 9.

1. `git pull`, then run the tests (above).
2. `echo ${WS_TOKEN:+set}` prints `set`.
3. Delete the practice logs: `rm -f logs/*.log` (on Linux or Codespaces the files belong to Docker, so use `sudo rm -f logs/*.log`)
4. Start clean, pointed at production:
   ```
   docker compose down -v
   WS_ENDPOINT=production docker compose up
   ```
5. Check that both consumers log `ASSIGNED partitions` with different partitions, and that the producer logs `BOS`.
6. After `EOS`, check that `logs/sender-*.log` shows `FINAL: /submit HTTP 200` with `"on_time": true`.
7. **Before** `docker compose down`, save the container output:
   ```
   docker compose logs > logs/production-run.log
   ```
8. Commit and push the production logs:
   ```
   git add logs/
   git commit -m "Production run logs"
   git push
   ```
