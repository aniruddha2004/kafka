# Distributed Order Processing --- Kafka Lab

## Part 3: Producing Records Without Keys

This document records the first hands-on Kafka data experiment after
creating the `orders` topic.

The purpose was to understand:

-   Kafka records
-   Record keys vs record values
-   Partition assignment
-   Offsets
-   No-key producer behavior
-   Why application fields such as `user_id` are not automatically Kafka
    keys
-   Why keys become important for ordering and partitioning

------------------------------------------------------------------------

# 1. Starting State

The Kafka cluster consisted of:

``` text
kafka-1 → Broker ID 1
kafka-2 → Broker ID 2
kafka-3 → Broker ID 3
```

The `orders` topic had:

``` text
Partitions:         4
Replication factor: 3
```

The topic had:

``` text
P0
P1
P2
P3
```

Replication and broker failure had already been tested.

------------------------------------------------------------------------

# 2. Produce the First Order

We first used Kafka's built-in console producer rather than writing
Python.

The producer was started from inside `kafka-2`:

``` bash
/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders
```

The producer displayed:

``` text
>
```

We entered:

``` json
{"order_id":"ORD-1001","user_id":"USER-42","product":"laptop","amount":75000}
```

The console producer did not display a success message after sending the
record. That is normal.

The important point is that the record was sent to Kafka.

------------------------------------------------------------------------

# 3. Inspect the First Record

We used the console consumer:

``` bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --from-beginning \
  --property print.partition=true \
  --property print.offset=true \
  --max-messages 1
```

The observed output was:

``` text
Partition:3     Offset:0        {"order_id":"ORD-1001","user_id":"USER-42","product":"laptop","amount":75000}
Processed a total of 1 messages
```

Therefore:

``` text
orders
└── Partition 3
      └── Offset 0
          └── ORD-1001
```

The first record landed in:

``` text
Partition = 3
Offset    = 0
```

------------------------------------------------------------------------

# 4. Understanding a Kafka Record

A Kafka record can conceptually be represented as:

``` text
┌─────────────────────────────────────┐
│             Kafka Record             │
├─────────────────────────────────────┤
│ Key       → optional                 │
│ Value     → application data         │
│ Headers   → optional                 │
│ Timestamp → associated timestamp     │
└─────────────────────────────────────┘
```

In our first experiment, we provided only a value.

Conceptually:

``` text
Key   = null

Value =
{"order_id":"ORD-1001","user_id":"USER-42","product":"laptop","amount":75000}
```

This distinction is extremely important.

------------------------------------------------------------------------

# 5. `user_id` Is Not Automatically a Kafka Key

Our JSON contained:

``` json
{
  "order_id": "ORD-1001",
  "user_id": "USER-42",
  "product": "laptop",
  "amount": 75000
}
```

It is tempting to think that Kafka sees:

``` text
user_id = USER-42
```

and automatically uses it to determine the partition.

It does not.

Kafka sees the record approximately as:

``` text
Key   = null
Value = complete JSON document
```

Kafka does not parse arbitrary JSON application data and decide that a
field such as `user_id` should be the partition key.

If the application wants `user_id` to be the Kafka key, it must
explicitly send it as the record key.

This will be the subject of the next experiment.

------------------------------------------------------------------------

# 6. Understanding the Partition

The record was stored in:

``` text
Partition 3
```

The topic has four partitions:

``` text
orders
├── P0
├── P1
├── P2
└── P3
```

Kafka distributes records among partitions according to the producer's
partitioning strategy.

Because this record had no key:

``` text
Key = null
```

the producer used its no-key partitioning behavior.

The record therefore ended up in P3.

The important mental model is:

``` text
Record
  │
  ├── Key = null
  │
  ▼
Producer's no-key partitioning strategy
  │
  ▼
Partition 3
```

Do not simplify this to:

``` text
No key → random partition every time
```

Modern Kafka producers use a sticky/no-key partitioning strategy that
can keep sending records to one partition for a batch before changing
partitions.

The exact behavior is affected by producer batching and timing.

------------------------------------------------------------------------

# 7. Understanding the Offset

The record was:

``` text
Partition: 3
Offset:    0
```

An offset is the position of a record within its partition.

For example:

``` text
P3

Offset 0 → ORD-1001
Offset 1 → ORD-1002
Offset 2 → ORD-1003
Offset 3 → ORD-1004
```

Offsets are partition-local.

There is not one global offset sequence shared by all partitions.

Therefore this is possible:

``` text
P0 → Offset 0
P1 → Offset 0
P2 → Offset 0
P3 → Offset 0
```

Those are four different positions in four different partition logs.

------------------------------------------------------------------------

# 8. Produce Multiple Records Without Keys

We then started the console producer again:

``` bash
/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders
```

We entered these records one at a time:

``` json
{"order_id":"ORD-1002","user_id":"USER-1","product":"phone","amount":50000}
```

``` json
{"order_id":"ORD-1003","user_id":"USER-2","product":"tablet","amount":30000}
```

``` json
{"order_id":"ORD-1004","user_id":"USER-3","product":"monitor","amount":25000}
```

``` json
{"order_id":"ORD-1005","user_id":"USER-4","product":"keyboard","amount":5000}
```

The intended sixth record was:

``` json
{"order_id":"ORD-1006","user_id":"USER-5","product":"mouse","amount":2500}
```

but this record was **not actually entered**, so it was never produced.

The following records were then entered:

``` json
{"order_id":"ORD-1007","user_id":"USER-6","product":"headphones","amount":8000}
```

``` json
{"order_id":"ORD-1008","user_id":"USER-7","product":"camera","amount":60000}
```

``` json
{"order_id":"ORD-1009","user_id":"USER-8","product":"watch","amount":15000}
```

The producer session was stopped with:

``` text
Ctrl+C
```

------------------------------------------------------------------------

# 9. Inspect the Records

We then consumed the topic from the beginning:

``` bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --from-beginning \
  --property print.partition=true \
  --property print.offset=true \
  --max-messages 9
```

The observed output was:

``` text
Partition:2     Offset:0        {"order_id":"ORD-1002","user_id":"USER-1","product":"phone","amount":50000}
Partition:2     Offset:1        {"order_id":"ORD-1003","user_id":"USER-2","product":"tablet","amount":30000}
Partition:2     Offset:2        {"order_id":"ORD-1004","user_id":"USER-3","product":"monitor","amount":25000}
Partition:2     Offset:3        {"order_id":"ORD-1005","user_id":"USER-4","product":"keyboard","amount":5000}
Partition:2     Offset:4        {"order_id":"ORD-1007","user_id":"USER-6","product":"headphones","amount":8000}
Partition:2     Offset:5        {"order_id":"ORD-1008","user_id":"USER-7","product":"camera","amount":60000}
Partition:2     Offset:6        {"order_id":"ORD-1009","user_id":"USER-8","product":"watch","amount":15000}
Partition:3     Offset:0        {"order_id":"ORD-1001","user_id":"USER-42","product":"laptop","amount":75000}
Processed a total of 8 messages
```

The command requested up to nine messages, but Kafka returned eight
because only eight records had actually been produced.

------------------------------------------------------------------------

# 10. Actual Partition Distribution

Our observed state was:

``` text
Partition 0
└── 0 records

Partition 1
└── 0 records

Partition 2
├── Offset 0 → ORD-1002
├── Offset 1 → ORD-1003
├── Offset 2 → ORD-1004
├── Offset 3 → ORD-1005
├── Offset 4 → ORD-1007
├── Offset 5 → ORD-1008
└── Offset 6 → ORD-1009

Partition 3
└── Offset 0 → ORD-1001
```

Therefore:

``` text
P0 → 0 records
P1 → 0 records
P2 → 7 records
P3 → 1 record
```

This is a small experimental sample and should not be interpreted as
proof that Kafka permanently favors P2.

------------------------------------------------------------------------

# 11. Why Did the Records Cluster on P2?

All of these records were produced without Kafka keys:

``` text
Key = null
```

Modern Kafka producers use a sticky/no-key partitioning strategy.
Instead of necessarily choosing a new partition for every record, the
producer can stay on a partition while accumulating a batch and then
switch.

In this interactive experiment, that resulted in:

``` text
ORD-1002 ─┐
ORD-1003  │
ORD-1004  │
ORD-1005  │
ORD-1007  ├──→ Partition 2
ORD-1008  │
ORD-1009 ─┘
```

The exact distribution of a small interactive producer session can
depend on batching and timing.

The important lesson is:

``` text
No key
   ↓
No key-based partition selection
   ↓
Producer's no-key partitioning behavior
   ↓
Records can temporarily cluster on a partition
```

This is why the simplistic statement:

``` text
"No key means random partition for every message"
```

is not an accurate model for modern Kafka producers.

------------------------------------------------------------------------

# 12. Why `user_id` Did Not Affect Partitioning

Although the records contained different user IDs:

``` text
USER-1
USER-2
USER-3
USER-4
USER-6
USER-7
USER-8
```

they were all part of the JSON value.

Kafka did not use those fields as keys.

For example:

``` text
Kafka Record

Key:
null

Value:
{
  "order_id": "ORD-1002",
  "user_id": "USER-1",
  "product": "phone",
  "amount": 50000
}
```

Kafka does not automatically inspect:

``` text
"user_id"
```

and use it as a partition key.

If the application wants `user_id` to determine partition placement, it
must explicitly send:

``` text
Kafka key = USER-1
```

------------------------------------------------------------------------

# 13. Why Kafka Keys Matter

Suppose one user places several orders:

``` text
USER-42

ORD-1001
ORD-1012
ORD-1037
ORD-1089
```

If these records are distributed arbitrarily:

``` text
ORD-1001 → P0
ORD-1012 → P3
ORD-1037 → P1
ORD-1089 → P2
```

then Kafka's per-partition ordering guarantee does not provide ordering
across those records.

Instead, the application can use:

``` text
Kafka key = USER-42
```

Then the partitioning process conceptually becomes:

``` text
USER-42
   │
   ▼
partitioner
   │
   ▼
P2
```

Subsequent records using the same key will normally map to the same
partition:

``` text
USER-42 → P2
USER-42 → P2
USER-42 → P2
USER-42 → P2
```

Because records in a partition are ordered, this gives us ordering for
that key.

This is a central Kafka design pattern.

------------------------------------------------------------------------

# 14. Current Mental Model

We have now observed this complete path:

``` text
Producer
   │
   │ Kafka record
   │
   ├── Key = null
   └── Value = JSON
   │
   ▼
Partitioner
   │
   ▼
Partition
   │
   ▼
Offset
   │
   ▼
Kafka log
```

For our first record:

``` text
Key       = null
Value     = ORD-1001 JSON
Partition = 3
Offset    = 0
```

For the subsequent no-key records, the observed distribution was:

``` text
P2 → ORD-1002 through ORD-1009, excluding ORD-1006
P3 → ORD-1001
```

------------------------------------------------------------------------

# 15. Lessons Learned

At the end of this experiment, we understand:

-   A Kafka record has a key and value; the key is optional.
-   JSON fields inside the value are not automatically Kafka keys.
-   Partitioning happens before the record is appended to a partition.
-   Offsets are local to individual partitions.
-   Kafka guarantees ordering within a partition, not across the entire
    topic.
-   Records without keys use the producer's no-key partitioning
    strategy.
-   Modern Kafka uses sticky/no-key behavior rather than simply randomly
    selecting a partition for every record.
-   Explicit keys allow applications to control partition affinity.
-   Keys are particularly useful when records belonging to the same
    entity need ordered processing.
-   Partitioning and key design are closely connected to scalability and
    ordering.

------------------------------------------------------------------------

# 16. Next Experiment

The next experiment will explicitly introduce Kafka keys.

We will produce records such as:

``` text
USER-1: {...}
USER-2: {...}
USER-1: {...}
USER-3: {...}
USER-1: {...}
```

and inspect:

``` text
Kafka key
    ↓
partitioner
    ↓
partition
    ↓
offset
```

The goal is to observe that repeated records using the same key are
routed to the same partition.

This will lead directly into:

-   Kafka record keys
-   Hash-based partitioning
-   Partition affinity
-   Ordering by key
-   Why keys matter for distributed systems
-   Hot partitions and bad key design
