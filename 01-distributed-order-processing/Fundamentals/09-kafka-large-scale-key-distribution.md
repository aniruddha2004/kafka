# Distributed Order Processing — Kafka Lab

## Part 9: Large-Scale Key Distribution

This document records the final experiment in the partitioning/key-design section.

The purpose was to compare:

1. A single hot key
2. A small number of distinct keys
3. A large number of distinct keys

and observe how the number and distribution of keys affect Kafka partition utilization.

---

# 1. Experiment Setup

A fresh Kafka topic was created:

```text
distribution-test
```

Configuration:

```text
Partitions: 4
Replication factor: 3
```

The topic was created using:

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-2:19092 \
  --create \
  --topic distribution-test \
  --partitions 4 \
  --replication-factor 3
```

Kafka returned:

```text
Created topic distribution-test.
```

The topic was then inspected:

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-2:19092 \
  --describe \
  --topic distribution-test
```

Actual output:

```text
Topic: distribution-test        TopicId: R5wkUGSpT2u3E4l5-VZh2w PartitionCount: 4       ReplicationFactor: 3    Configs:
        Topic: distribution-test        Partition: 0    Leader: 2       Replicas: 2,3,1 Isr: 2,3,1      Elr:    LastKnownElr:
        Topic: distribution-test        Partition: 1    Leader: 3       Replicas: 3,1,2 Isr: 3,1,2      Elr:    LastKnownElr:
        Topic: distribution-test        Partition: 2    Leader: 1       Replicas: 1,2,3 Isr: 1,2,3      Elr:    LastKnownElr:
        Topic: distribution-test        Partition: 3    Leader: 3       Replicas: 3,2,1 Isr: 3,2,1      Elr:    LastKnownElr:
```

All replicas were in the ISR, so the topic was healthy.

---

# 2. Produce 10,000 Different Keys

We generated 10,000 records using:

```text
USER-1
USER-2
USER-3
...
USER-10000
```

Each record had a unique key.

The producer command was:

```bash
for i in $(seq 1 10000); do
  echo "USER-$i:ORDER-$i"
done | /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic distribution-test \
  --property parse.key=true \
  --property key.separator=:
```

This produced records such as:

```text
USER-1:ORDER-1
USER-2:ORDER-2
USER-3:ORDER-3
...
USER-10000:ORDER-10000
```

---

# 3. Inspect the Partition Distribution

We used:

```bash
/opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka-2:19092 \
  --topic distribution-test
```

Actual result:

```text
distribution-test:0:2522
distribution-test:1:2529
distribution-test:2:2426
distribution-test:3:2523
```

The total is:

```text
2522 + 2529 + 2426 + 2523 = 10000
```

Therefore all 10,000 records were accounted for.

---

# 4. Ideal Distribution

With:

```text
10,000 records
4 partitions
```

the ideal average would be:

```text
10,000 / 4 = 2,500 records per partition
```

Actual results:

| Partition | Records | Difference from 2,500 | Percentage |
|---|---:|---:|---:|
| P0 | 2,522 | +22 | 25.22% |
| P1 | 2,529 | +29 | 25.29% |
| P2 | 2,426 | -74 | 24.26% |
| P3 | 2,523 | +23 | 25.23% |

The busiest partition was:

```text
P1 = 2,529
```

The least busy was:

```text
P2 = 2,426
```

Difference:

```text
2,529 - 2,426 = 103 records
```

or approximately 1.03 percentage points of the total workload.

This is a very healthy distribution.

---

# 5. Compare With the Hot-Key Experiment

Earlier, we created a `hot-orders` topic and produced:

```text
100 records
key = HOT-USER
```

The result was:

```text
P0 → 100
P1 → 0
P2 → 0
P3 → 0
```

Distribution:

```text
100% / 0% / 0% / 0%
```

This was an extreme hot partition.

---

# 6. Compare With 100 Different Keys

We then produced another 100 records using:

```text
USER-1
USER-2
...
USER-100
```

The second batch was distributed as:

```text
P0 → 27
P1 → 31
P2 → 16
P3 → 26
```

Distribution:

```text
27% / 31% / 16% / 26%
```

This was substantially better than the single-key workload, but still somewhat uneven.

The sample contained only 100 records, so statistical variation was more noticeable.

---

# 7. Three Experiments Together

The progression was:

```text
One key:

100 / 0 / 0 / 0
```

Then:

```text
100 different keys:

27 / 31 / 16 / 26
```

Then:

```text
10,000 different keys:

25.22 / 25.29 / 24.26 / 25.23
```

Conceptually:

```text
             Partition distribution

One key
P0 ████████████████████████████████████████ 100%
P1                                             0%
P2                                             0%
P3                                             0%


100 keys
P0 ███████████████████████████              27%
P1 ███████████████████████████████          31%
P2 ████████████████                         16%
P3 ██████████████████████████               26%


10,000 keys
P0 █████████████████████████                25.22%
P1 █████████████████████████                25.29%
P2 ████████████████████████                 24.26%
P3 █████████████████████████                25.23%
```

The larger key space produces a distribution much closer to the expected average.

---

# 8. Why the Large Sample Becomes More Even

For keyed records, Kafka deterministically maps keys to partitions using its partitioning strategy.

Conceptually:

```text
key
 ↓
hash / partitioner
 ↓
partition
```

For example:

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

When many reasonably distributed keys are used, the aggregate distribution tends toward an approximately even distribution.

This is a statistical effect.

It is not a guarantee that every partition will contain exactly the same number of records.

---

# 9. Kafka Does Not Guarantee 25/25/25/25

The result should not be interpreted as:

> Kafka guarantees exactly 25% of records per partition.

Kafka does not perform dynamic load balancing of keyed records.

It does not continuously inspect:

```text
P0 load
P1 load
P2 load
P3 load
```

and redirect the next record to the least-loaded partition.

Instead, the key determines the partition.

Therefore:

```text
Well-distributed keys
        ↓
Usually well-distributed partitions
```

while:

```text
Skewed keys
        ↓
Potentially skewed partitions
```

---

# 10. Key Cardinality

This experiment introduced the concept of **key cardinality**.

Cardinality means:

> The number of distinct values in a key space.

For example:

```text
key = country
```

might have only a few hundred possible values.

This is relatively low cardinality.

Whereas:

```text
key = user_id
```

could have millions of distinct values.

This is high cardinality.

Higher cardinality generally gives the partitioner more opportunity to distribute records across partitions.

However, high cardinality alone does not guarantee good distribution.

---

# 11. Key Frequency Distribution Also Matters

Consider:

```text
1,000,000 distinct users
```

This sounds like a very good key space.

But imagine:

```text
USER-1 → 500,000 records
USER-2 → 10 records
USER-3 → 10 records
...
```

The key space has high cardinality, but one key is extremely dominant.

Because:

```text
USER-1
   ↓
same key
   ↓
same partition
```

that partition can become hot.

Therefore, two properties matter:

```text
Key cardinality
+
Frequency distribution across keys
```

A good partition key generally needs enough distinct values and reasonably distributed traffic.

---

# 12. Relation to the Order Processing Project

Our original system was:

```text
Order API
    │
    ▼
 Kafka
    │
    ├── P0
    ├── P1
    ├── P2
    └── P3
         │
         ▼
    Consumer Group
         │
    ┌────┼────┐
    ▼    ▼    ▼
   W1   W2   W3
```

If we choose:

```text
key = user_id
```

then:

```text
same user
    ↓
same partition
    ↓
ordered orders for that user
```

This can be desirable.

But if one user produces an enormous amount of traffic:

```text
USER-42
    ↓
P2
    ↓
very large workload
    ↓
hot partition
```

the partition can become a bottleneck.

Therefore, key design must balance:

```text
Ordering requirements
        +
Traffic distribution
```

---

# 13. The Core Trade-off

The partition-key decision can be summarized as:

```text
Same key
   ↓
Same partition
   ↓
Ordering
```

while:

```text
Different well-distributed keys
   ↓
Multiple partitions
   ↓
Parallelism
```

But:

```text
Highly skewed key
   ↓
One partition receives disproportionate traffic
   ↓
Hot partition
   ↓
Potential consumer bottleneck
```

The correct key is therefore not simply:

> "Whatever distributes the records."

It must preserve the ordering semantics the application actually requires.

---

# 14. Existing Records Are Not Automatically Redistributed

In the `hot-orders` topic, after the first 100 hot-key records:

```text
P0 = 100
P1 = 0
P2 = 0
P3 = 0
```

we added 100 records using many different keys.

The final distribution became:

```text
P0 = 127
P1 = 31
P2 = 16
P3 = 26
```

The original 100 records remained on P0.

Kafka did not move them to other partitions.

This reflects the append-only nature of Kafka partition logs.

Changing the key strategy for future records does not redistribute historical records.

---

# 15. What This Experiment Demonstrated

We have now experimentally demonstrated:

| Concept | Observation |
|---|---|
| Same key | Repeated key maps to the same partition |
| Hot partition | 100 identical-key records all landed on P0 |
| Multiple keys | Records were distributed across all partitions |
| Small sample | 100 keys produced noticeable variation |
| Large sample | 10,000 keys produced approximately even distribution |
| Key cardinality | More distinct keys provide more opportunities for distribution |
| Key skew | A dominant key can still create a hot partition |
| Consumer scaling | More consumers cannot split one partition |
| Historical records | Existing records are not automatically redistributed |
| Partition-key design | Must balance ordering and traffic distribution |

---

# 16. Current Mental Model

The full relationship is now:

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
          ┌────────────┼────────────┐
          ▼            ▼            ▼
         P0           P1           P2 ... P3
          │            │            │
          └────────────┼────────────┘
                       ▼
                 Consumer Group
                       │
              Partition assignment
                       │
          ┌────────────┼────────────┐
          ▼            ▼            ▼
       Worker 1     Worker 2     Worker 3 ...
```

The essential rules are:

```text
Same key
    ↓
Same partition
```

```text
Same partition
    ↓
Ordering
```

```text
Different partitions
    ↓
Parallelism
```

```text
Skewed keys
    ↓
Hot partitions
```

---

# 17. Next Stage

The partition/key section is now complete.

The next stage moves us back toward the actual distributed order-processing application.

We will now focus on **consumer groups, offsets, and worker processing behavior** before building the Python application.

The remaining major Kafka concepts for this project are:

1. Consumer groups and partition assignment — already explored experimentally
2. Rebalancing when consumers join/leave — already explored
3. Offsets and committed offsets
4. Consumer lag
5. At-least-once processing
6. Duplicate processing
7. Manual vs automatic offset commits
8. Consumer failure and recovery
9. Retention
10. Broker failure and leader election
11. ISR behavior during broker failure
12. Producer acknowledgements (`acks`)
13. Durability and delivery semantics
14. Idempotent producer
15. Building the Python producer
16. Building Python worker consumers
17. PostgreSQL integration
18. End-to-end order processing
19. Failure injection into the complete application
20. Measuring throughput and scaling

The next logical experiment is **offsets and consumer lag**, because this is the bridge between the console experiments and the eventual real worker application.
