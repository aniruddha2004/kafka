# Distributed Order Processing — Kafka Lab

## Part 7: Partitions, Parallelism, and Ordering

This document records the hands-on experiments demonstrating the relationship between Kafka partitions, consumer parallelism, keys, and ordering.

The experiments build on the previous consumer-group and rebalancing experiments.

Current Kafka setup:

```text
Kafka cluster:
    kafka-1 → Broker ID 1
    kafka-2 → Broker ID 2
    kafka-3 → Broker ID 3

Topic:
    orders

Partitions:
    4

Replication factor:
    3

Consumer group:
    order-workers
```

The main concepts demonstrated in this section are:

- Partition count vs consumer count
- Consumer parallelism
- Maximum useful parallelism
- Idle consumers
- Partitions as the unit of assignment
- Partitions as the unit of parallelism
- Same key → same partition
- Ordering within a partition
- No global ordering across partitions
- Why key design affects both ordering and scalability
- The relationship between partitions and consumer groups

---

# 1. Partition Count and Consumer Count

The `orders` topic contains four partitions:

```text
orders
├── P0
├── P1
├── P2
└── P3
```

The consumer group is:

```text
order-workers
```

We experimentally varied the number of consumers while keeping the topic at four partitions.

The results were:

| Consumers | Partitions | Observed behavior |
|---:|---:|---|
| 1 | 4 | One consumer owns all four partitions |
| 2 | 4 | Partitions split approximately 2/2 |
| 3 | 4 | Partitions split approximately 2/1/1 |
| 4 | 4 | One partition per consumer |
| 5 | 4 | Four consumers receive partitions; one has none |

The central relationship is:

```text
Useful partition-level parallelism = min(partitions, consumers)
```

For this topic:

```text
partitions = 4
```

Therefore the maximum partition-level parallelism is:

```text
4
```

Adding a fifth consumer does not create a fifth parallel processing stream for this topic.

---

# 2. One Consumer and Four Partitions

We started one consumer:

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --group order-workers \
  --property print.partition=true \
  --property print.offset=true
```

The group description showed:

```text
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID
order-workers   orders          0          0               0               0               console-consumer-ecebe5c9-60c6-43ea-bb04-8ea81f018659
order-workers   orders          1          7               7               0               console-consumer-ecebe5c9-60c6-43ea-bb04-8ea81f018659
order-workers   orders          2          12              12              0               console-consumer-ecebe5c9-60c6-43ea-bb04-8ea81f018659
order-workers   orders          3          10              10              0               console-consumer-ecebe5c9-60c6-43ea-bb04-8ea81f018659
```

The same consumer ID appeared for all four partitions.

Conceptually:

```text
4 partitions
     │
     ▼
1 consumer
     │
 ┌───┼───┬───┐
 ▼   ▼   ▼   ▼
P0  P1  P2  P3
```

A single consumer can therefore own multiple partitions.

---

# 3. Two Consumers and Four Partitions

We started a second consumer in the same group:

```text
--group order-workers
```

The group description showed:

```text
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID
order-workers   orders          2          12              12              0               console-consumer-ecebe5c9-60c6-43ea-bb04-8ea81f018659
order-workers   orders          3          10              10              0               console-consumer-ecebe5c9-60c6-43ea-bb04-8ea81f018659
order-workers   orders          0          0               0               0               console-consumer-3dd73134-42fa-4fbf-b4da-412b964ee2cb
order-workers   orders          1          7               7               0               console-consumer-3dd73134-42fa-4fbf-b4da-412b964ee2cb
```

The assignment was:

```text
Consumer A → P2, P3
Consumer B → P0, P1
```

Conceptually:

```text
                 order-workers
                      │
             ┌────────┴────────┐
             │                 │
         Consumer A        Consumer B
             │                 │
          P2    P3           P0    P1
```

Kafka rebalanced the group when the second consumer joined.

The exact assignment can vary. Kafka's assignment strategy determines which consumer receives which partition.

The important point is that the partitions were distributed between the two group members.

---

# 4. Three Consumers and Four Partitions

A third consumer was then added.

The observed assignment was:

```text
Consumer A → P0, P1
Consumer B → P2
Consumer C → P3
```

The actual group output was:

```text
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID
order-workers   orders          0          0               0               0               console-consumer-3dd73134-42fa-4fbf-b4da-412b964ee2cb
order-workers   orders          1          7               7               0               console-consumer-3dd73134-42fa-4fbf-b4da-412b964ee2cb
order-workers   orders          2          12              12              0               console-consumer-72ecc3f6-017c-4ee0-9d49-3e4ba80837c9
order-workers   orders          3          10              10              0               console-consumer-ecebe5c9-60c6-43ea-bb04-8ea81f018659
```

Therefore:

```text
4 partitions
3 consumers

→ 2 / 1 / 1 distribution
```

Kafka cannot split four partitions perfectly evenly across three consumers.

---

# 5. Four Consumers and Four Partitions

A fourth consumer was added.

The actual output showed:

```text
P0 → console-consumer-1bde8728-c754-4561-855d-90889ab3a0a3
P1 → console-consumer-3dd73134-42fa-4fbf-b4da-412b964ee2cb
P2 → console-consumer-72ecc3f6-017c-4ee0-9d49-3e4ba80837c9
P3 → console-consumer-ecebe5c9-60c6-43ea-bb04-8ea81f018659
```

Therefore:

```text
Consumer 1 → P0
Consumer 2 → P1
Consumer 3 → P2
Consumer 4 → P3
```

Conceptually:

```text
                  order-workers
                       │
        ┌──────────────┼──────────────┐
        │              │              │
       C1             C2             C3             C4
        │              │              │              │
       P0             P1             P2             P3
```

This is the point at which all four partitions have an individual consumer.

Therefore:

```text
partitions = 4
consumers = 4

maximum partition-level parallelism = 4
```

---

# 6. Five Consumers and Four Partitions

A fifth consumer was then started.

The group description still showed only four partition assignments:

```text
P0 → console-consumer-1bde8728-c754-4561-855d-90889ab3a0a3
P1 → console-consumer-3dd73134-42fa-4fbf-b4da-412b964ee2cb
P2 → console-consumer-72ecc3f6-017c-4ee0-9d49-3e4ba80837c9
P3 → console-consumer-7ae9b416-d0ed-4118-b24f-dfb48e7e8fd3
```

The fifth consumer did not appear in a partition row because it had no partition assignment.

Conceptually:

```text
                 order-workers
                      │
       ┌──────┬───────┼───────┬──────┐
       │      │       │       │      │
      C1     C2      C3      C4      C5
       │      │       │       │      │
      P0     P1      P2      P3     IDLE
```

This demonstrated:

```text
partitions = 4
consumers = 5

useful parallelism = min(4, 5) = 4
```

The fifth consumer cannot process a fifth partition because no fifth partition exists.

---

# 7. Why Partitions Are the Unit of Parallelism

We then reduced the group to two consumers.

The group assignment was:

```text
Consumer A → P0, P1
Consumer B → P2, P3
```

This is important because Kafka does not split an individual partition between multiple consumers in the same group.

For example, Kafka does not assign:

```text
P3:
    record 1 → Consumer A
    record 2 → Consumer B
    record 3 → Consumer A
```

Instead:

```text
P3 → one consumer in the group
```

and that consumer processes the records belonging to P3.

This makes the partition the fundamental unit of assignment and parallelism.

---

# 8. Same Key Experiment

We deliberately produced five records using the same key:

```text
USER-HOT
```

The producer command was:

```bash
/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --property parse.key=true \
  --property key.separator=:
```

Records produced:

```text
USER-HOT:ORDER-HOT-1
USER-HOT:ORDER-HOT-2
USER-HOT:ORDER-HOT-3
USER-HOT:ORDER-HOT-4
USER-HOT:ORDER-HOT-5
```

All five records landed on Partition 3:

```text
Partition:3     Offset:10       ORDER-HOT-1
Partition:3     Offset:11       ORDER-HOT-2
Partition:3     Offset:12       ORDER-HOT-3
Partition:3     Offset:13       ORDER-HOT-4
Partition:3     Offset:14       ORDER-HOT-5
```

At the time, the group assignment was:

```text
Consumer A → P0, P1
Consumer B → P2, P3
```

Therefore Consumer B owned P3 and processed all five records.

Conceptually:

```text
USER-HOT
    │
    ▼
partitioner
    │
    ▼
P3
    │
    ▼
Consumer B
    │
    ├── ORDER-HOT-1
    ├── ORDER-HOT-2
    ├── ORDER-HOT-3
    ├── ORDER-HOT-4
    └── ORDER-HOT-5
```

This demonstrated that Kafka does not distribute records from one partition among multiple consumers in the same group.

---

# 9. Why This Creates Hot Partitions

Suppose a production system receives:

```text
1,000,000 records
```

and a poorly chosen key causes all of them to map to P3.

Then the distribution could look like:

```text
P0 → very little traffic
P1 → very little traffic
P2 → very little traffic
P3 → 1,000,000 records 🔥
```

Even with:

```text
4 consumers
```

the assignment would still be approximately:

```text
C1 → P0
C2 → P1
C3 → P2
C4 → P3 🔥
```

Adding more consumers does not split P3.

This is why key selection and partition distribution are important for Kafka system design.

---

# 10. Ordering Experiment

We then demonstrated ordering with two keys:

```text
USER-A
USER-B
```

The producer was started with:

```bash
/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --property parse.key=true \
  --property key.separator=:
```

Records were produced in this order:

```text
USER-A:A1
USER-A:A2
USER-A:A3
USER-A:A4
USER-B:B1
USER-B:B2
USER-B:B3
USER-B:B4
```

The records were entered across two producer sessions:

First session:

```text
USER-A:A1
USER-A:A2
USER-A:A3
USER-A:A4
USER-B:B1
```

Second session:

```text
USER-B:B2
USER-B:B3
USER-B:B4
```

This did not change the Kafka behavior. The records were appended normally.

There was one shell mistake after the producer was stopped:

```text
bash: USER-B\:B1: command not found
```

This happened because `USER-B:B1` was accidentally typed at the Bash prompt after exiting the producer.

That command did not affect Kafka or the topic.

---

# 11. USER-A Ordering

The actual output showed:

```text
Partition:0 | Offset:0 | USER-A | A1
Partition:0 | Offset:1 | USER-A | A2
Partition:0 | Offset:2 | USER-A | A3
Partition:0 | Offset:3 | USER-A | A4
```

Therefore:

```text
USER-A → P0

A1 → A2 → A3 → A4
```

The records with the same key were placed on the same partition and appeared in increasing offset order.

---

# 12. USER-B Ordering

The actual output showed:

```text
Partition:1 | Offset:7 | USER-B | B1
Partition:1 | Offset:8 | USER-B | B2
Partition:1 | Offset:9 | USER-B | B3
Partition:1 | Offset:10 | USER-B | B4
```

Therefore:

```text
USER-B → P1

B1 → B2 → B3 → B4
```

Again, the same key mapped to the same partition and the records maintained their order within that partition.

---

# 13. Same Key → Same Partition → Ordering

The experiments now provide a concrete chain:

```text
Same key
    ↓
same partition
    ↓
increasing offsets
    ↓
ordering within that partition
```

For USER-A:

```text
USER-A
   ↓
P0
   ↓
0 → 1 → 2 → 3
   ↓
A1 → A2 → A3 → A4
```

For USER-B:

```text
USER-B
   ↓
P1
   ↓
7 → 8 → 9 → 10
   ↓
B1 → B2 → B3 → B4
```

---

# 14. Kafka Does Not Guarantee Global Ordering

This is one of the most important Kafka concepts.

Kafka does not maintain one global ordered stream for the entire topic.

Instead, each partition is an independent ordered log:

```text
P0:
    A1
    A2
    A3
    A4

P1:
    B1
    B2
    B3
    B4

P2:
    ...

P3:
    ...
```

Kafka guarantees ordering within each partition.

It does not guarantee a global ordering such as:

```text
A1
A2
A3
A4
B1
B2
B3
B4
```

across multiple partitions.

For example, if A and B are on different partitions, Kafka does not promise that:

```text
A4
```

must be observed before:

```text
B1
```

or vice versa.

---

# 15. Why This Enables Parallelism

The same design that limits global ordering also enables parallel processing.

For example:

```text
orders
   │
   ├── P0 ──→ Consumer 1
   │
   ├── P1 ──→ Consumer 2
   │
   ├── P2 ──→ Consumer 3
   │
   └── P3 ──→ Consumer 4
```

Each consumer can process its partition independently.

Therefore Kafka provides:

```text
Ordering within partition
+
Parallelism across partitions
```

This is a core Kafka design principle.

---

# 16. The Trade-off

There is an important distributed-systems trade-off:

```text
More partitions
      ↓
More potential parallelism
      ↓
More consumers can work simultaneously
```

But:

```text
More partitions
      ↓
More independent ordered logs
      ↓
No single global ordering across the topic
```

Therefore Kafka design often involves balancing:

```text
                Kafka Topic
                    │
          ┌─────────┴─────────┐
          │                   │
     Parallelism           Ordering
          │                   │
   More partitions      Ordering per partition
          │                   │
   More consumers        Same key → same partition
```

---

# 17. Correct Mental Model

Do not think:

```text
Kafka orders messages.
```

The more precise model is:

```text
Kafka orders records within each partition.
```

For this project:

```text
orders
│
├── P0 → ordered log
├── P1 → ordered log
├── P2 → ordered log
└── P3 → ordered log
```

The topic is therefore a collection of independently ordered logs.

---

# 18. Current Understanding

At this point, the project has demonstrated:

### Consumer scaling

```text
1 consumer  → all 4 partitions
2 consumers → ~2 partitions each
3 consumers → ~2/1/1
4 consumers → 1 partition each
5 consumers → 1 consumer has no assignment
```

### Partition-level parallelism

```text
Maximum useful parallelism = number of partitions
```

for a consumer group, assuming enough consumers and no other bottlenecks.

### Key-based partitioning

```text
Same key
    ↓
Same partition
```

### Ordering

```text
Same partition
    ↓
Ordered offsets
    ↓
Ordering preserved
```

### Parallelism vs ordering

```text
Across partitions → parallel processing
Within a partition → ordered processing
```

### Hot partition risk

```text
Bad key distribution
        ↓
One partition receives disproportionate traffic
        ↓
One consumer becomes a bottleneck
        ↓
Adding consumers does not split that partition
```

---

# 19. Next Experiment

The next experiment will return to the hot-partition problem and make it larger.

We will generate a larger workload and inspect how records are distributed across:

```text
P0
P1
P2
P3
```

Then we will compare a badly distributed workload with a better key distribution.

The goal will be to move from:

```text
"Same key goes to the same partition"
```

to the real production engineering question:

> How do you design partition keys so that you preserve the ordering you need without creating a hot partition?

That is where Kafka partitioning becomes a system-design problem rather than just a Kafka command-line exercise.
