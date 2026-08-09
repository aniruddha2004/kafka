# Distributed Order Processing

A hands-on Kafka learning project: a small distributed order processing pipeline built on a **3-broker Kafka cluster (KRaft mode)** with a **PostgreSQL** sink.

- A **Python producer** publishes keyed order events to a Kafka topic.
- A **Python worker (consumer)** consumes those events as part of a consumer group, processes them, and inserts rows into Postgres.
- The `Fundamentals/` folder contains learning notes/experiments covering the Kafka concepts used here (partitions, consumer groups, ordering, replication, acks, hot partitions, etc.).
- `docker-compose-explained.md` walks through the Kafka cluster compose file in detail.

## Architecture

```
┌────────────┐     keyed orders      ┌─────────────────────────────┐
│  Producer  │ ────────────────────► │  Kafka cluster (3 brokers)  │
│  (python)  │  topic: keyed-orders  │  kafka-1 / kafka-2 / kafka-3│
└────────────┘                       └──────────────┬──────────────┘
                                                    │  consume (group: keyed-orders)
                                             ┌──────▼──────┐
                                             │   Worker    │
                                             │  (python)   │
                                             └──────┬──────┘
                                                    │  INSERT
                                             ┌──────▼──────┐
                                             │ PostgreSQL  │
                                             │  orders_db  │
                                             └─────────────┘
```

## Project Layout

```
distributed-order-processing/
├── Fundamentals/                  # Kafka concepts learning notes (01–10)
├── app/
│   ├── producer/
│   │   └── main.py                # Produces keyed order events
│   └── worker/
│       ├── main.py                # Consumer loop (consumer group: keyed-orders)
│       ├── processor.py           # Order processing + DB insert
│       └── database.py            # Postgres connection config
├── docker-compose.yaml            # 3-broker Kafka 4.0 cluster (KRaft)
├── docker-compose.postgres.yaml   # PostgreSQL 17
├── docker-compose-explained.md    # Detailed walkthrough of the Kafka compose file
└── postgres-data/                 # Postgres data volume (DO NOT commit)
```

## Prerequisites

- Docker & Docker Compose
- Python 3.x
- Python packages (install in a virtualenv):
  ```bash
  pip install kafka-python psycopg[binary]
  ```

## Step 1 — Start the Kafka cluster

From this directory:

```bash
docker compose up -d
```

Verify the brokers are up:

```bash
docker ps
```

## Step 2 — Start PostgreSQL

```bash
docker compose -f docker-compose.postgres.yaml up -d
```

## Step 3 — Create the `orders` table

Exec into the Postgres container:

```bash
docker exec -it order-postgres psql -U orders_user -d orders_db
```

Then create the table:

```sql
CREATE TABLE orders (
    id BIGSERIAL PRIMARY KEY,
    order_id VARCHAR(100) NOT NULL UNIQUE,
    user_id VARCHAR(100) NOT NULL,
    product VARCHAR(100) NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
```

## Step 4 — Create the Kafka topic

Exec into one of the Kafka containers:

```bash
docker exec -it kafka-2 bash
```

Create the `keyed-orders` topic (4 partitions, replication factor 3):

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-2:19092 \
  --create \
  --topic keyed-orders \
  --partitions 4 \
  --replication-factor 3
```

Expected output:

```
Created topic keyed-orders.
```

Describe it to verify:

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-2:19092 \
  --describe \
  --topic keyed-orders
```

Expected output:

```
Topic: keyed-orders     TopicId: PWn77flEQX63UUONYqbs9w PartitionCount: 4       ReplicationFactor: 3        Configs:
        Topic: keyed-orders     Partition: 0    Leader: 3       Replicas: 3,1,2 Isr: 3,1,2 Elr:     LastKnownElr:
        Topic: keyed-orders     Partition: 1    Leader: 1       Replicas: 1,2,3 Isr: 1,2,3 Elr:     LastKnownElr:
        Topic: keyed-orders     Partition: 2    Leader: 2       Replicas: 2,3,1 Isr: 2,3,1 Elr:     LastKnownElr:
        Topic: keyed-orders     Partition: 3    Leader: 3       Replicas: 3,2,1 Isr: 3,2,1 Elr:     LastKnownElr:
```

## Step 5 — Run the app (producer + worker)

Run these in **separate terminal tabs** so you can watch events flow in real time.

**Tab 1 — start the worker (consumer) first:**

```bash
python app/worker/main.py
```

You should see:

```
Order worker started...
```

(The `DeprecationWarning: value_deserializer does not implement kafka.serializer.Deserializer` warning from kafka-python is harmless for this learning setup.)

**Tab 2 — run the producer:**

```bash
python app/producer/main.py
```

Producer output:

```
Produced ORD-REALTIME-0014 → partition=0, offset=1
Produced ORD-REALTIME-0015 → partition=2, offset=5
Produced ORD-REALTIME-0016 → partition=2, offset=6
Produced ORD-REALTIME-0017 → partition=2, offset=7
Produced ORD-REALTIME-0018 → partition=2, offset=8
Produced ORD-REALTIME-0019 → partition=2, offset=9
```

Worker output (as it consumes and stores):

```
Order worker started...
Received order: ORD-REALTIME-0014 | user=USER-114 | product=phone | amount=40000 | partition=0 | offset=1
Processing order ORD-REALTIME-0014 for user USER-114
Order ORD-REALTIME-0014 stored in PostgreSQL
Received order: ORD-REALTIME-0015 | user=USER-115 | product=laptop | amount=75000 | partition=2 | offset=5
Processing order ORD-REALTIME-0015 for user USER-115
Order ORD-REALTIME-0015 stored in PostgreSQL
...
```

> Note: the producer sends with `key=order["user_id"]`, so all orders for the same user always land on the same partition (key partition affinity) — that's why ordering per user is preserved.

## Step 6 — Verify consumer group lag

Exec into a Kafka container and describe the consumer group:

```bash
docker exec -it kafka-2 bash
```

```bash
/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-2:19092 \
  --describe \
  --group keyed-orders
```

This shows per-partition `CURRENT-OFFSET`, `LOG-END-OFFSET` and `LAG` for the `keyed-orders` group — handy for confirming the worker has caught up (lag = 0).

## Step 7 — Verify rows in the database

```bash
docker exec -it order-postgres psql -U orders_user -d orders_db
```

```sql
SELECT * FROM orders;
```

```
 id |     order_id      | user_id  | product |  amount  |          created_at
----+-------------------+----------+---------+----------+-------------------------------
  1 | ORD-REALTIME-0007 | USER-107 | phone   | 40000.00 | 2026-08-09 14:03:40.723713+00
  2 | ORD-REALTIME-0012 | USER-112 | laptop  | 75000.00 | 2026-08-09 14:03:40.740972+00
  ...
 12 | ORD-REALTIME-0019 | USER-119 | phone   | 40000.00 | 2026-08-09 14:08:05.987361+00
(12 rows)
```

## Fundamentals Notes

The `Fundamentals/` directory contains hands-on experiment notes (recommended reading order):

1. `01-kafka-initial-setup.md` — cluster bootstrap basics
2. `02-kafka-topic-replication-failure-experiment.md` — replication & broker failure
3. `03-kafka-producing-without-keys.md` — round-robin distribution
4. `04-kafka-keys-partition-affinity-ordering.md` — keyed partitioning & ordering
5. `05-kafka-consumers-groups-offsets-lag.md` — consumer groups, offsets, lag
6. `06-kafka-consumer-groups-rebalancing.md` — rebalancing behaviour
7. `07-kafka-partitions-parallelism-ordering.md` — parallelism vs ordering
8. `08-kafka-hot-partitions.md` — skewed load across partitions
9. `09-kafka-large-scale-key-distribution.md` — key distribution at scale
10. `10-kafka-acks-isr-min-insync.md` — durability settings (acks, ISR, min.insync.replicas)

## Teardown

```bash
docker compose down
docker compose -f docker-compose.postgres.yaml down
```

Also remove the Postgres data directory if you want a clean slate (it persists between runs):

```bash
sudo rm -rf postgres-data
```
