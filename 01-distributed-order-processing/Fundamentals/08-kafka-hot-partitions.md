# Distributed Order Processing — Kafka Lab

## Part 8: Hot Partitions and Partition-Key Distribution

This document records the hands-on experiments demonstrating Kafka hot partitions, key-based partitioning, skewed workloads, and why partition-key design matters for scalability.

This experiment uses a dedicated topic:

```text
hot-orders
```

Current Kafka setup:

```text
Kafka cluster:
    kafka-1 → Broker ID 1
    kafka-2 → Broker ID 2
    kafka-3 → Broker ID 3

Topic:
    hot-orders

Partitions:
    4

Replication factor:
    3
```

The main concepts demonstrated are:

- Key-based partitioning
- Same key → same partition
- Hot partitions
- Partition skew
- Why adding consumers does not split a hot partition
- Why keys are not simply "load balancing"
- Distribution across multiple keys
- Small-sample variation
- Existing records are not redistributed when key strategy changes
- Partition-key design as a distributed-systems concern

---

# 1. Why We Created a Separate Topic

The original `orders` topic already contains many records from previous experiments.

Instead of mixing the hot-partition workload into that topic, we created:

```text
hot-orders
```

with:

```text
4 partitions
replication factor = 3
```

This makes the experiment easier to measure.

---

# 2. Create the `hot-orders` Topic

The topic was created using:

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-2:19092 \
  --create \
  --topic hot-orders \
  --partitions 4 \
  --replication-factor 3
```

Kafka returned:

```text
Created topic hot-orders.
```

We then described the topic:

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-2:19092 \
  --describe \
  --topic hot-orders
```

Actual output:

```text
Topic: hot-orders       TopicId: aG6_hVKtQz6r8og5Qjs4cA PartitionCount: 4       ReplicationFactor: 3    Configs:
        Topic: hot-orders       Partition: 0    Leader: 3       Replicas: 3,1,2 Isr: 3,1,2      Elr:    LastKnownElr:
        Topic: hot-orders       Partition: 1    Leader: 1       Replicas: 1,2,3 Isr: 1,2,3      Elr:    LastKnownElr:
        Topic: hot-orders       Partition: 2    Leader: 2       Replicas: 2,3,1 Isr: 2,3,1      Elr:    LastKnownElr:
        Topic: hot-orders       Partition: 3    Leader: 1       Replicas: 1,3,2 Isr: 1,3,2      Elr:    LastKnownElr:
```

All replicas were initially in the ISR.

The topic was therefore healthy and ready for the experiment.

---

# 3. Experiment 1 — 100 Records With the Same Key

The first experiment deliberately creates a bad partitioning pattern.

We produced 100 records where every record used:

```text
key = HOT-USER
```

The records were generated with:

```bash
for i in $(seq 1 100); do
  echo "HOT-USER:ORDER-$i"
done | /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic hot-orders \
  --property parse.key=true \
  --property key.separator=:
```

This generated:

```text
HOT-USER:ORDER-1
HOT-USER:ORDER-2
HOT-USER:ORDER-3
...
HOT-USER:ORDER-100
```

Every record had the same key.

---

# 4. Inspecting the Partition Offsets

Initially, we attempted to use:

```bash
/opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell ...
```

Kafka 4.0.0 in this environment does not provide that class, resulting in:

```text
Error: Could not find or load main class kafka.tools.GetOffsetShell
Caused by: java.lang.ClassNotFoundException: kafka.tools.GetOffsetShell
```

The Kafka 4 command available in the container is:

```bash
/opt/kafka/bin/kafka-get-offsets.sh
```

We therefore used:

```bash
/opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka-2:19092 \
  --topic hot-orders
```

The result was:

```text
hot-orders:0:100
hot-orders:1:0
hot-orders:2:0
hot-orders:3:0
```

This means:

```text
Partition 0 → 100 records
Partition 1 →   0 records
Partition 2 →   0 records
Partition 3 →   0 records
```

Because offsets represent the next position, P0 contains offsets:

```text
0 ... 99
```

which is 100 records.

---

# 5. Why Did All 100 Records Go to P0?

Every record had:

```text
key = HOT-USER
```

Conceptually, Kafka's key-based partitioning performs a deterministic mapping:

```text
HOT-USER
    ↓
partitioner / hash
    ↓
Partition 0
```

Therefore:

```text
HOT-USER → P0
```

for every record.

Kafka does not dynamically examine current partition load and decide:

```text
P0 is busy → send next record to P1
```

The key determines the partition.

This is why the same key is useful for ordering but can also create a hot partition.

---

# 6. The Resulting Hot Partition

The distribution was:

```text
P0 → 100 🔥
P1 →   0
P2 →   0
P3 →   0
```

Conceptually:

```text
                    hot-orders

P0  ████████████████████████████████████████  100
P1                                                0
P2                                                0
P3                                                0
```

This is an extreme example of a **hot partition**.

A hot partition is a partition receiving disproportionately more traffic than the others.

---

# 7. Why More Consumers Do Not Fix This

Suppose the consumer group has four consumers:

```text
C1 → P0
C2 → P1
C3 → P2
C4 → P3
```

The workload is still:

```text
P0 → 100
P1 →   0
P2 →   0
P3 →   0
```

Therefore:

```text
C1 → 100 records 🔥
C2 →   0
C3 →   0
C4 →   0
```

Adding more consumers cannot split P0 among consumers in the same group.

The partition is the unit of assignment.

Therefore the bottleneck is:

```text
HOT-USER
    ↓
P0
    ↓
one consumer
```

not:

```text
HOT-USER
    ↓
all consumers
```

This is why simply increasing the consumer count does not solve a hot-partition problem.

---

# 8. Important Nuance — Keys Are Not Bad

The lesson is NOT:

```text
Never use Kafka keys.
```

Keys are extremely useful.

For example, in an order-processing system we might choose:

```text
key = user_id
```

This provides an important property:

```text
same user
    ↓
same partition
    ↓
ordered records for that user
```

The engineering problem is therefore:

> What entity requires ordering, and will the chosen key distribute traffic sufficiently well?

A good key needs to balance both:

```text
Ordering requirements
+
Traffic distribution
```

---

# 9. Experiment 2 — 100 Different Keys

We then produced another 100 records, but this time every record had a different key:

```text
USER-1
USER-2
USER-3
...
USER-100
```

The command was:

```bash
for i in $(seq 1 100); do
  echo "USER-$i:ORDER-$i"
done | /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic hot-orders \
  --property parse.key=true \
  --property key.separator=:
```

This generated records such as:

```text
USER-1:ORDER-1
USER-2:ORDER-2
USER-3:ORDER-3
...
USER-100:ORDER-100
```

---

# 10. Partition Distribution After the Second Batch

We inspected offsets again:

```bash
/opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka-2:19092 \
  --topic hot-orders
```

Actual result:

```text
hot-orders:0:127
hot-orders:1:31
hot-orders:2:16
hot-orders:3:26
```

The first experiment had already inserted:

```text
P0 = 100
P1 = 0
P2 = 0
P3 = 0
```

Therefore the second batch of 100 records was distributed as:

```text
P0 → 27 new records
P1 → 31 new records
P2 → 16 new records
P3 → 26 new records
```

Check:

```text
27 + 31 + 16 + 26 = 100
```

The final totals were therefore:

```text
P0 → 127
P1 → 31
P2 → 16
P3 → 26
```

---

# 11. Comparing the Two Workloads

## Workload A — One key

```text
100 records
key = HOT-USER
```

Distribution:

```text
P0 → 100
P1 →   0
P2 →   0
P3 →   0
```

This is severely skewed.

---

## Workload B — 100 different keys

```text
100 records
keys = USER-1 ... USER-100
```

New-record distribution:

```text
P0 → 27
P1 → 31
P2 → 16
P3 → 26
```

This is substantially more distributed.

The exact distribution is not guaranteed to be:

```text
25 / 25 / 25 / 25
```

because partition assignment is based on key hashing rather than a round-robin load-balancing algorithm.

---

# 12. Why the Second Distribution Is Not Exactly 25/25/25/25

It is tempting to think:

```text
100 records / 4 partitions = 25 each
```

but Kafka does not simply assign:

```text
Record 1 → P0
Record 2 → P1
Record 3 → P2
Record 4 → P3
...
```

For keyed records, the key is mapped deterministically to a partition.

Conceptually:

```text
USER-1
   ↓
hash(USER-1)
   ↓
P?

USER-2
   ↓
hash(USER-2)
   ↓
P?

USER-3
   ↓
hash(USER-3)
   ↓
P?
```

With only 100 keys, some statistical variation is normal.

Our observed distribution was:

```text
27%
31%
16%
26%
```

rather than:

```text
25%
25%
25%
25%
```

The important difference is that traffic was spread across all four partitions instead of being concentrated in one.

---

# 13. Partitioning Is Not Dynamic Load Balancing

This experiment demonstrates an important distinction.

Kafka does not continuously measure:

```text
P0 load
P1 load
P2 load
P3 load
```

and dynamically redirect records to the least-loaded partition.

Instead, the partitioner determines where a keyed record goes.

Therefore:

```text
Good key distribution
        ↓
Traffic distributed
        ↓
Partitions utilized
        ↓
Consumers can work in parallel
```

while:

```text
Bad / skewed key distribution
        ↓
One partition receives disproportionate traffic
        ↓
One consumer becomes a bottleneck
        ↓
Other consumers may be underutilized
```

---

# 14. Existing Records Are Not Redistributed

After the second experiment, the topic contained:

```text
P0 → 127
P1 → 31
P2 → 16
P3 → 26
```

The reason P0 remained much larger is that its first 100 records were already written there.

Introducing new keys does not cause Kafka to move the old records from P0 to other partitions.

Kafka partitions are append-only logs.

Conceptually:

```text
Before:

P0 → 100
P1 → 0
P2 → 0
P3 → 0

Add better-distributed keys:

P0 → 100 + 27 = 127
P1 →      31
P2 →      16
P3 →      26
```

Kafka does not automatically rebalance historical records between partitions.

---

# 15. Why This Matters in a Real Order System

Suppose the order-processing system uses:

```text
key = country
```

and 70% of orders come from one country.

The workload might become:

```text
P0 → 70,000 🔥
P1 → 10,000
P2 → 10,000
P3 → 10,000
```

With consumers:

```text
C1 → P0 🔥
C2 → P1
C3 → P2
C4 → P3
```

C1 becomes the bottleneck.

Adding:

```text
C5
C6
C7
```

does not make P0 process its records across those additional consumers.

This is why partition-key design is a distributed-systems design decision rather than merely a Kafka configuration detail.

---

# 16. The Key Design Trade-off

A key can provide ordering:

```text
same entity
    ↓
same key
    ↓
same partition
    ↓
ordering preserved
```

But a poorly distributed key can create a hot partition:

```text
same popular entity/key
    ↓
huge volume
    ↓
same partition
    ↓
hot partition
```

Therefore, when choosing a key, ask:

1. What records must be ordered relative to each other?
2. How many distinct key values will exist?
3. Are some key values dramatically more frequent than others?
4. Will the key distribute traffic across the available partitions?
5. Is the required ordering worth the potential loss of distribution?

---

# 17. Current Mental Model

At this point the relationship can be represented as:

```text
                  Producer
                     │
                     ▼
                   Record
                     │
                     ▼
                   Key
                     │
                     ▼
               Partitioner
                     │
          ┌──────────┼──────────┐
          ▼          ▼          ▼
         P0         P1         P2 ... P3
          │          │          │
          └──────────┼──────────┘
                     ▼
                Consumer Group
                     │
              Partition assignment
                     │
          ┌──────────┼──────────┐
          ▼          ▼          ▼
         C1         C2         C3 ...
```

The important properties are:

```text
Same key
    ↓
same partition
```

and:

```text
Same partition
    ↓
ordered records
```

while:

```text
Different partitions
    ↓
potential parallelism
    ↓
no global ordering guarantee
```

---

# 18. Experiments Completed So Far

We have now experimentally demonstrated:

| Concept | Result |
|---|---|
| 4 partitions | `hot-orders` has P0–P3 |
| RF=3 | Each partition has three replicas |
| Same key | All 100 `HOT-USER` records went to P0 |
| Hot partition | P0 received 100 while others received 0 |
| Consumer bottleneck | A consumer owning P0 would process the hot workload |
| More consumers | Cannot split one partition within a consumer group |
| Multiple keys | `USER-1` ... `USER-100` distributed across all partitions |
| Distribution | 27 / 31 / 16 / 26 for the second batch |
| Hashing | Different keys can map to different partitions |
| No automatic redistribution | Existing P0 records remained on P0 |

---

# 19. Next Experiment

The next experiment will increase the sample size substantially.

We will use:

```text
10,000 different keys
```

instead of:

```text
100 different keys
```

This lets us observe the statistical behavior of the partitioner with a much larger workload.

We expect the distribution to become much closer to the approximate ideal:

```text
P0 ≈ 25%
P1 ≈ 25%
P2 ≈ 25%
P3 ≈ 25%
```

There will still be some variation.

We will perform this in a fresh topic so the previous hot-partition records do not contaminate the measurements.

The progression will therefore be:

```text
One key:
100 / 0 / 0 / 0

100 keys:
27 / 31 / 16 / 26

10,000 keys:
approximately 25% / 25% / 25% / 25%
```

The purpose is not to memorize these numbers. The purpose is to understand why a well-distributed key space allows Kafka's partitions to provide useful parallelism.
