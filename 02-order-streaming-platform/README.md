# 02 — Order Streaming Platform

A hands-on **Kafka stream-processing** project. Where Project 1 used Kafka mainly as message transport, this project uses Kafka as an **event-streaming platform**: events go in, get filtered / grouped / repartitioned / windowed / aggregated continuously by a stream processor, and land in derived output topics — all in real time.

- An **event producer** (kafka-python) continuously generates user events.
- A **Quix Streams** application consumes them, branches into 3 independent topologies, and computes **5-second tumbling-window counts** in **event time** with a **30-second grace period**.
- A **raw consumer** (kafka-python) observes the source stream for debugging.
- **No** PostgreSQL / Redis / ClickHouse / Grafana / Connect — intentionally Kafka-only.

## Architecture

```
                        EVENT PRODUCER
                              |  key = user_id
                              v
                    ┌───────────────────────┐
                    │      user-events      │  4 partitions, RF 3
                    └───────────┬───────────┘
                                │
            ┌───────────────────┴───────────────────┐
            │                                       │
   raw-stream-consumers               purchase-window-processor
   (observer, prints events)          (Quix Streams app)
                                                │
                    ┌───────────────────────────┼───────────────────────────┐
                    │                           │                           │
             PURCHASE BRANCH           USER ACTIVITY                PRODUCT ACTIVITY
                    │                           │                           │
            filter: purchase              (no filter)                 (no filter)
                    │                           │                           │
        group_by(product_id)         group_by(user_id)          group_by(product_id)
                    │                           │                           │
              repartition                  repartition                repartition
                    │                           │                           │
              5s tumbling                 5s tumbling                 5s tumbling
              window + Count             window + Count              window + Count
                    │                           │                           │
                    v                           v                           v
            purchase-counts             user-activity              popular-products
```

## Project Layout

```
02-order-streaming-platform/
├── app/
│   ├── producer/
│   │   └── main.py              # Continuous event producer → user-events
│   ├── consumer/
│   │   └── main.py              # Raw observer consumer (raw-stream-consumers)
│   ├── stream_processor/
│   │   └── main.py              # Quix Streams app: 3 branches, windowed counts
│   └── window_test/
│       ├── main.py              # Small test topology (window-test-* topics)
│       └── producer.py          # Hand-crafted events for late-event tests
├── state/                       # Quix local RocksDB state (DO NOT commit)
├── PROJECT_2_REAL_TIME_STREAMING_SYSTEM_README.txt   # Raw learning notes
└── README.md                    # This file
```

> Note: this project **reuses the 3-broker Kafka cluster from Project 1**
> (`01-distributed-order-processing/docker-compose.yaml`). It does not ship
> its own compose file.

## Prerequisites

- Docker & Docker Compose
- Python 3.x + virtualenv
- Python packages:
  ```bash
  pip install kafka-python quixstreams
  ```
- The Kafka cluster from Project 1 running.

## Step 1 — Start the Kafka cluster

From the **Project 1** directory:

```bash
cd ../01-distributed-order-processing
docker compose up -d
```

Brokers are reachable from the host at `localhost:9092`, `localhost:9094`, `localhost:9096`.

## Step 2 — Create the input topic

Exec into a broker:

```bash
docker exec -it kafka-2 bash
```

Create `user-events` (4 partitions, RF 3):

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-2:19092 \
  --create \
  --topic user-events \
  --partitions 4 \
  --replication-factor 3
```

The output topics (`purchase-counts`, `user-activity`, `popular-products`)
and Quix's internal `repartition__…` / `changelog__…` topics are created
automatically by the Quix application when the processor starts.

## Step 3 — Run the pipeline

Use **separate terminal tabs**.

**Tab 1 — stream processor (start it first so it's ready):**

```bash
python app/stream_processor/main.py
```

**Tab 2 — event producer:**

```bash
python app/producer/main.py
```

Producer output:

```
EVT-000123 | user=USER-42 | event=purchase | product=PROD-103 | partition=2 | offset=481
EVT-000124 | user=USER-7  | event=product_view | product=PROD-101 | partition=1 | offset=655
...
```

**Tab 3 (optional) — raw observer consumer:**

```bash
python app/consumer/main.py
```

This just prints the source stream. It belongs to a **different consumer
group** (`raw-stream-consumers`) than the Quix app
(`purchase-window-processor`), so both independently receive all events —
if they shared a group, Kafka would split partitions between them instead.

## Step 4 — Watch the results

Option A — console consumer on an output topic (from inside a broker):

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic purchase-counts \
  --from-beginning \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true \
  --property key.separator=" | "
```

You'll get one record per closed window per product, e.g.:

```
Partition:1 | Offset:12 | PROD-103 | {"count":5,"start":1786338980000,"end":1786338985000}
```

(Substitution recommended as `.final()` only emits once the window has closed, i.e. after its end + 30s grace.)

Option B — generic verification commands:

```bash
# List topics (note the internal repartition__/changelog__ topics)
/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-2:19092 --list

# Consumer lag for the processor group
/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-2:19092 \
  --describe \
  --group purchase-window-processor

# Topic offsets
/opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka-2:19092 \
  --topic user-events
```

During normal operation `LAG = 0` — the processor keeps up with the producer.

## The three branches

All branches consume the same `user-events` stream and independently produce
their own output topic:

| Branch | Filter | Grouped by | Output topic |
|--------|--------|-----------|--------------|
| 1 — Purchases | `event_type == "purchase"` | `product_id` | `purchase-counts` |
| 2 — User activity | *(none)* | `user_id` | `user-activity` |
| 3 — Product activity | *(none)* | `product_id` | `popular-products` |

Each uses a 5-second tumbling window, `Count()` aggregation, `.final()`
results, and `grace_ms=30000`.

> "popular-products" is just the topic name — it's really a count of all
> interactions per product per window, not a ranking algorithm.

## Event time & late events

- The producer embeds a **seconds** timestamp in each record; the processor
  converts it to **milliseconds** via a `timestamp_extractor`, so windowing
  uses **event time**, not processing time. All three branches share that.
- Events arriving after a window has closed are still accepted as long as
  they're within the 30s grace period.
- `app/window_test/` is a small isolated test-topology (`window-test-events`
  → `window-test-results`) with `grace_ms=5000`, used to experiment with
  late events using hand-crafted timestamps (`producer.py`).

## Scaling & rebalancing

Run multiple copies of the processor, all with the same consumer group:

```bash
python app/stream_processor/main.py   # instance A
python app/stream_processor/main.py   # instance B
```

With 4 input partitions and 2 instances, Kafka splits partitions (e.g. A →
P0, P1 and B → P2, P3). Kill one instance and the survivor picks up all 4
after a rebalance. **Partitions are the unit of parallelism**: with 4
partitions, a 5th/6th instance stays idle.

## Processing guarantee

The app runs with **at-least-once** semantics (Quix default): records are
never silently lost, but a crash before offset commit can cause
reprocessing. Any external side-effect (e.g. a DB write — as in Project 1)
therefore needs to be **idempotent** (e.g. keyed on `event_id`).

## Gotchas learned (write-up from the experiments)

1. `auto_offset_reset="earliest"` only applies when the group has **no
   committed offsets** — it does not replay the topic on every restart.
   Use a new group or reset offsets to reprocess old data.
2. Manually-written windowing code based on "time since first event
   received" (processing time) behaves differently from Quix's
   event-time-aligned windows.
3. Events with artificially old timestamps get **skipped** when they fall
   outside the grace period (that's expected — seen with
   `late_by_ms=169000` vs `grace_ms=5000`).
4. Multiple `group_by()` calls in one topology need **unique `name=`
   values** (`purchase_count_by_product`, `user_activity_by_user`,
   `product_activity_by_product`), otherwise Quix raises `GroupByDuplicate`.
5. A console consumer is independent of the Quix app — if it shows nothing,
   the output topic probably just has no records yet (`.final()` emits only
   after window close + grace).
6. Quix auto-creates internal topics with the app's partition/replication
   config, but **output** topics use defaults unless you configure them
   explicitly — worth managing explicitly in a production setup.

## Internals: what Quix creates on Kafka

Running the topology produces these topic families:

- **Application outputs**: `purchase-counts`, `user-activity`, `popular-products`
- **Repartition topics** (one per `group_by`), e.g.
  `repartition__purchase-window-processor--user-events--purchase_count_by_product`
- **Changelog topics** backing stateful window stores, e.g.
  `changelog__purchase-window-processor--…` (some with
  `cleanup.policy=compact`)

Plus a local RocksDB state directory (`./state/<consumer-group>/…`) used for
windowed state. Changelogs let that state be rebuilt on restart.

## Teardown

Stop the Python processes (Ctrl+C), then from Project 1:

```bash
docker compose down
```

To also reset the app's local state / offsets, delete the state directory
and (optionally) the consumer groups:

```bash
rm -rf state/
docker exec -it kafka-2 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-2:19092 --delete --group purchase-window-processor
```

## Key concepts exercised

- Kafka as event-streaming backbone (not just transport)
- Stream topology branching (1 input → 3 independent outputs)
- `filter` / `group_by` / repartition / window / aggregate
- Event-time tumbling windows, grace periods, late events
- Stateful processing + changelog topics + local RocksDB state
- Consumer groups for independent pipelines on the same topic
- Scaling via partitions & rebalancing on instance failure
- Consumer lag & backpressure as observability primitives
- At-least-once delivery ➜ need for idempotent side effects

---

For the deeper narrative + experiment log, see
`PROJECT_2_REAL_TIME_STREAMING_SYSTEM_README.txt` (the raw notes this README
was distilled from).
