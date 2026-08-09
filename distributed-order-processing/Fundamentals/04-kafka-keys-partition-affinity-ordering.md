# Distributed Order Processing --- Kafka Lab

## Part 4: Kafka Keys, Partition Affinity, and Ordering

This document records the next hands-on Kafka experiment after the
no-key producer experiment.

The goal was to understand, experimentally:

-   Kafka record keys
-   Explicit key/value separation
-   Key-based partition selection
-   Same key → same partition
-   Multiple keys → same partition
-   Partition-local ordering
-   Why keys are important in order-processing systems
-   The relationship between key design and hot partitions

------------------------------------------------------------------------

# 1. Starting State

The Kafka cluster consisted of three brokers:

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

The topic therefore contained:

``` text
P0
P1
P2
P3
```

Before this experiment, we had already produced records without Kafka
keys.

The no-key records were stored with:

``` text
Key = null
```

We had established that fields inside the JSON value, such as:

``` json
"user_id": "USER-1"
```

are not automatically treated as Kafka keys.

------------------------------------------------------------------------

# 2. The Difference Between a Value Field and a Kafka Key

A Kafka record conceptually contains:

``` text
┌─────────────────────────────────────┐
│             Kafka Record            │
├─────────────────────────────────────┤
│ Key       → optional                │
│ Value     → application data        │
│ Headers   → optional                │
│ Timestamp → associated timestamp    │
└─────────────────────────────────────┘
```

Previously, our record looked like:

``` text
Key = null

Value =
{
  "order_id": "ORD-1002",
  "user_id": "USER-1",
  "product": "phone",
  "amount": 50000
}
```

Kafka does not automatically inspect the JSON value and decide:

``` text
"user_id" → Kafka key
```

If the application wants `user_id` to control partitioning, it must
explicitly send:

``` text
Kafka key = USER-1
```

------------------------------------------------------------------------

# 3. Start the Keyed Console Producer

We used Kafka's console producer with:

``` bash
/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --property parse.key=true \
  --property key.separator=:
```

The important settings were:

``` text
parse.key=true
```

and:

``` text
key.separator=:
```

This tells the console producer to interpret an input line as:

``` text
KEY:VALUE
```

For example:

``` text
USER-1:{"order_id":"ORD-1010","user_id":"USER-1","product":"laptop","amount":75000}
```

is interpreted as:

``` text
Key:
USER-1

Value:
{"order_id":"ORD-1010","user_id":"USER-1","product":"laptop","amount":75000}
```

------------------------------------------------------------------------

# 4. Produce Records With Repeated Keys

We deliberately produced six records:

``` text
USER-1:{"order_id":"ORD-1010","user_id":"USER-1","product":"laptop","amount":75000}
```

``` text
USER-2:{"order_id":"ORD-1011","user_id":"USER-2","product":"phone","amount":50000}
```

``` text
USER-1:{"order_id":"ORD-1012","user_id":"USER-1","product":"monitor","amount":25000}
```

``` text
USER-3:{"order_id":"ORD-1013","user_id":"USER-3","product":"keyboard","amount":5000}
```

``` text
USER-1:{"order_id":"ORD-1014","user_id":"USER-1","product":"mouse","amount":2500}
```

``` text
USER-2:{"order_id":"ORD-1015","user_id":"USER-2","product":"headphones","amount":8000}
```

The producer was then stopped with:

``` text
Ctrl+C
```

The deliberate pattern was:

``` text
USER-1 → 3 records
USER-2 → 2 records
USER-3 → 1 record
```

This allowed us to test repeated-key behavior.

------------------------------------------------------------------------

# 5. Inspect Keys, Partitions, and Offsets

We used:

``` bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --from-beginning \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true \
  --property key.separator=" | " \
  --max-messages 14
```

The actual output for the keyed records was:

``` text
Partition:1 | Offset:0 | USER-2 | {"order_id":"ORD-1011","user_id":"USER-2","product":"phone","amount":50000}
Partition:1 | Offset:1 | USER-3 | {"order_id":"ORD-1013","user_id":"USER-3","product":"keyboard","amount":5000}
Partition:1 | Offset:2 | USER-2 | {"order_id":"ORD-1015","user_id":"USER-2","product":"headphones","amount":8000}

Partition:3 | Offset:0 | null | {"order_id":"ORD-1001","user_id":"USER-42","product":"laptop","amount":75000}
Partition:3 | Offset:1 | USER-1 | {"order_id":"ORD-1010","user_id":"USER-1","product":"laptop","amount":75000}
Partition:3 | Offset:2 | USER-1 | {"order_id":"ORD-1012","user_id":"USER-1","product":"monitor","amount":25000}
Partition:3 | Offset:3 | USER-1 | {"order_id":"ORD-1014","user_id":"USER-1","product":"mouse","amount":2500}

Partition:2 | Offset:0 | null | {"order_id":"ORD-1002","user_id":"USER-1","product":"phone","amount":50000}
Partition:2 | Offset:1 | null | {"order_id":"ORD-1003","user_id":"USER-2","product":"tablet","amount":30000}
Partition:2 | Offset:2 | null | {"order_id":"ORD-1004","user_id":"USER-3","product":"monitor","amount":25000}
Partition:2 | Offset:3 | null | {"order_id":"ORD-1005","user_id":"USER-4","product":"keyboard","amount":5000}
Partition:2 | Offset:4 | null | {"order_id":"ORD-1007","user_id":"USER-6","product":"headphones","amount":8000}
Partition:2 | Offset:5 | null | {"order_id":"ORD-1008","user_id":"USER-7","product":"camera","amount":60000}
Partition:2 | Offset:6 | null | {"order_id":"ORD-1009","user_id":"USER-8","product":"watch","amount":15000}
```

The output confirmed:

``` text
USER-1 → Partition 3
USER-2 → Partition 1
USER-3 → Partition 1
```

The exact partition numbers are specific to this topic and producer
configuration.

------------------------------------------------------------------------

# 6. Same Key → Same Partition

The most important observation was:

``` text
USER-1 → P3
USER-1 → P3
USER-1 → P3
```

Specifically:

``` text
Partition 3
├── Offset 1 → USER-1 → ORD-1010
├── Offset 2 → USER-1 → ORD-1012
└── Offset 3 → USER-1 → ORD-1014
```

Similarly:

``` text
Partition 1
├── Offset 0 → USER-2 → ORD-1011
├── Offset 1 → USER-3 → ORD-1013
└── Offset 2 → USER-2 → ORD-1015
```

Therefore both `USER-2` records were assigned to P1.

This demonstrates key-based partition affinity.

------------------------------------------------------------------------

# 7. Multiple Keys Can Share One Partition

An important observation was that:

``` text
USER-2 → P1
USER-3 → P1
```

Therefore a partition is not owned by one key.

The correct model is:

``` text
One key
   ↓
One selected partition

Many different keys
   ↓
Can map to the same partition
```

For example:

``` text
P1
├── USER-2
├── USER-3
├── USER-17
├── USER-42
└── USER-900
```

This is normal.

The partition is the unit of storage and ordering; keys are used to
determine partition affinity.

------------------------------------------------------------------------

# 8. How Key-Based Partitioning Works Conceptually

When a record has a key and no explicit partition is supplied, the
producer's partitioner uses the key to select a partition.

Conceptually:

``` text
USER-1
   │
   ▼
partitioner / hash
   │
   ▼
Partition 3
```

For the observed records:

``` text
USER-1 → P3
USER-2 → P1
USER-3 → P1
```

The exact internal hashing behavior belongs to the producer/client
implementation, but the important property is deterministic partition
affinity for a given key under a fixed topic partition count and
partitioning configuration.

------------------------------------------------------------------------

# 9. Demonstrating Ordering

We then created a dedicated ordering experiment using one key:

``` text
USER-100
```

We started the keyed console producer:

``` bash
/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --property parse.key=true \
  --property key.separator=:
```

We produced the following records in exactly this order:

``` text
USER-100:ORDER-1
USER-100:ORDER-2
USER-100:ORDER-3
USER-100:ORDER-4
USER-100:ORDER-5
```

The producer was then stopped with:

``` text
Ctrl+C
```

------------------------------------------------------------------------

# 10. Inspect the Ordering Experiment

We consumed the topic using:

``` bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --from-beginning \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true \
  --property key.separator=" | " \
  --max-messages 19
```

The complete observed output included:

``` text
Partition:1 | Offset:0 | USER-2 | {"order_id":"ORD-1011","user_id":"USER-2","product":"phone","amount":50000}
Partition:1 | Offset:1 | USER-3 | {"order_id":"ORD-1013","user_id":"USER-3","product":"keyboard","amount":5000}
Partition:1 | Offset:2 | USER-2 | {"order_id":"ORD-1015","user_id":"USER-2","product":"headphones","amount":8000}

Partition:3 | Offset:0 | null | {"order_id":"ORD-1001","user_id":"USER-42","product":"laptop","amount":75000}
Partition:3 | Offset:1 | USER-1 | {"order_id":"ORD-1010","user_id":"USER-1","product":"laptop","amount":75000}
Partition:3 | Offset:2 | USER-1 | {"order_id":"ORD-1012","user_id":"USER-1","product":"monitor","amount":25000}
Partition:3 | Offset:3 | USER-1 | {"order_id":"ORD-1014","user_id":"USER-1","product":"mouse","amount":2500}

Partition:2 | Offset:0 | null | {"order_id":"ORD-1002","user_id":"USER-1","product":"phone","amount":50000}
Partition:2 | Offset:1 | null | {"order_id":"ORD-1003","user_id":"USER-2","product":"tablet","amount":30000}
Partition:2 | Offset:2 | null | {"order_id":"ORD-1004","user_id":"USER-3","product":"monitor","amount":25000}
Partition:2 | Offset:3 | null | {"order_id":"ORD-1005","user_id":"USER-4","product":"keyboard","amount":5000}
Partition:2 | Offset:4 | null | {"order_id":"ORD-1007","user_id":"USER-6","product":"headphones","amount":8000}
Partition:2 | Offset:5 | null | {"order_id":"ORD-1008","user_id":"USER-7","product":"camera","amount":60000}
Partition:2 | Offset:6 | null | {"order_id":"ORD-1009","user_id":"USER-8","product":"watch","amount":15000}

Partition:2 | Offset:7 | USER-100 | ORDER-1
Partition:2 | Offset:8 | USER-100 | ORDER-2
Partition:2 | Offset:9 | USER-100 | ORDER-3
Partition:2 | Offset:10 | USER-100 | ORDER-4
Partition:2 | Offset:11 | USER-100 | ORDER-5
```

The consumer processed:

``` text
Processed a total of 19 messages
```

------------------------------------------------------------------------

# 11. Same Key and Same Partition

The five `USER-100` records were:

``` text
Partition 2
├── Offset 7  → USER-100 → ORDER-1
├── Offset 8  → USER-100 → ORDER-2
├── Offset 9  → USER-100 → ORDER-3
├── Offset 10 → USER-100 → ORDER-4
└── Offset 11 → USER-100 → ORDER-5
```

All five records were assigned to:

``` text
Partition 2
```

Therefore:

``` text
USER-100
   │
   ├── ORDER-1 → P2
   ├── ORDER-2 → P2
   ├── ORDER-3 → P2
   ├── ORDER-4 → P2
   └── ORDER-5 → P2
```

------------------------------------------------------------------------

# 12. Same Partition and Increasing Offsets

The offsets were:

``` text
ORDER-1 → 7
ORDER-2 → 8
ORDER-3 → 9
ORDER-4 → 10
ORDER-5 → 11
```

Therefore the partition log contains:

``` text
P2

Offset 7  → ORDER-1
Offset 8  → ORDER-2
Offset 9  → ORDER-3
Offset 10 → ORDER-4
Offset 11 → ORDER-5
```

The order in which the records were produced was preserved.

This is the practical demonstration of Kafka's partition-level ordering
guarantee.

------------------------------------------------------------------------

# 13. What Kafka Actually Guarantees

The correct statement is:

> Kafka guarantees ordering within a partition.

It does not provide one global ordering across all partitions.

For example:

``` text
P0:
A
B
C

P1:
D
E
F
```

Kafka guarantees:

``` text
A < B < C
D < E < F
```

within their respective partitions.

It does not provide a global guarantee such as:

``` text
A < D < B < E < C < F
```

across the entire topic.

------------------------------------------------------------------------

# 14. Why Keys Enable Per-Entity Ordering

Suppose our order system needs to process events for one user:

``` text
USER-42

Order created
Payment confirmed
Order packed
Order shipped
```

If we use:

``` text
Kafka key = USER-42
```

the events are mapped to the same partition:

``` text
USER-42
   │
   ▼
Partition X
   │
   ├── Offset 100 → Order created
   ├── Offset 101 → Payment confirmed
   ├── Offset 102 → Order packed
   └── Offset 103 → Order shipped
```

The consumer can therefore process the events in their partition order.

This is a common Kafka design pattern:

``` text
Entity ID
   ↓
Kafka key
   ↓
Partition
   ↓
Ordered event stream for that entity
```

------------------------------------------------------------------------

# 15. Important Limitation: A Key Does Not Own a Partition

We observed:

``` text
USER-2 → P1
USER-3 → P1
```

Therefore this would be incorrect:

``` text
USER-2 owns P1
```

The correct model is:

``` text
USER-2 ─┐
        ├──→ P1
USER-3 ─┘
```

A partition can contain records from many keys.

The key provides affinity; it does not create a dedicated partition.

------------------------------------------------------------------------

# 16. Key Design and Hot Partitions

Key selection has a major consequence for scalability.

Suppose a topic has:

``` text
P0
P1
P2
P3
```

and we have:

``` text
1,000,000 users
```

If `user_id` is a reasonably distributed key, the users can be spread
across the partitions.

Conceptually:

``` text
P0 → many users
P1 → many users
P2 → many users
P3 → many users
```

This can provide good distribution.

But imagine we choose:

``` text
country
```

as the key and most traffic has:

``` text
country = INDIA
```

Then:

``` text
INDIA
  │
  ▼
one partition
```

could result in:

``` text
P0 → 10%
P1 → 10%
P2 → 70% 🔥
P3 → 10%
```

This is a hot partition.

------------------------------------------------------------------------

# 17. The Key Trade-Off

Keys provide an important combination of:

``` text
Key
 │
 ├── deterministic partition affinity
 │
 ├── ordering for records mapped to that partition
 │
 └── ability to distribute work across partitions
```

But poor key design can cause:

``` text
Poor key
   ↓
Uneven partition distribution
   ↓
Hot partition
   ↓
Uneven broker/consumer load
   ↓
Reduced scalability
```

Therefore key design is an important distributed-systems decision.

------------------------------------------------------------------------

# 18. Current Mental Model

At this stage, the producer-to-partition path is:

``` text
                    Kafka Record
                         │
                 ┌───────┴───────┐
                 │               │
                Key            Value
                 │               │
            USER-100        Order JSON
                 │
                 ▼
             Partitioner
                 │
                 ▼
             Partition 2
                 │
                 ▼
              Offset
                 │
                 ▼
            Kafka log
```

For our actual `USER-100` experiment:

``` text
USER-100
    │
    ▼
Partition 2
    │
    ├── Offset 7  → ORDER-1
    ├── Offset 8  → ORDER-2
    ├── Offset 9  → ORDER-3
    ├── Offset 10 → ORDER-4
    └── Offset 11 → ORDER-5
```

This is the fundamental relationship we wanted to demonstrate.

------------------------------------------------------------------------

# 19. What We Have Learned So Far

The project has now demonstrated the following concepts hands-on:

### Cluster

``` text
3 Kafka brokers
```

### KRaft

``` text
3 controller voters
```

### Topic

``` text
orders
```

### Partitions

``` text
P0, P1, P2, P3
```

### Replication

``` text
Replication factor = 3
```

### Leaders and followers

Each partition has one leader and follower replicas.

### ISR

We observed ISR shrink when a broker failed and recover when it
returned.

### Broker failure

We killed Broker 3 and observed continued operation.

### Leader election

P0 moved from Broker 3 to Broker 1 after the leader failed.

### Broker recovery

Broker 3 returned and its replicas rejoined the ISR.

### No-key records

We produced records with:

``` text
Key = null
```

and observed the producer's no-key partitioning behavior.

### Kafka keys

We explicitly used:

``` text
USER-1
USER-2
USER-3
```

as record keys.

### Key-based partition affinity

Repeated keys mapped to the same partition.

### Ordering

`USER-100` records were stored as:

``` text
7 → ORDER-1
8 → ORDER-2
9 → ORDER-3
10 → ORDER-4
11 → ORDER-5
```

within the same partition.

### Hot partitions

We now understand how key design can create them, although we have not
deliberately reproduced one yet.

------------------------------------------------------------------------

# 20. Next Experiment --- Consumers

We have now built the producer side of our mental model:

``` text
Producer
   ↓
Record
   ↓
Key
   ↓
Partition
   ↓
Offset
   ↓
Kafka
```

The next major component is the consumer.

We will build:

``` text
Producer
    │
    ▼
 Kafka
    │
    ▼
Consumer
```

The first consumer experiment will introduce:

-   Kafka consumer
-   Consumer group
-   Partition assignment
-   `--group`
-   Consumer position
-   Why consuming a record does not delete it
-   Multiple consumers
-   Rebalancing

This will be the beginning of the actual distributed worker side of the
`orders` system.
