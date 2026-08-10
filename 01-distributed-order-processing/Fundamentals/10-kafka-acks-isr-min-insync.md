# Distributed Order Processing — Kafka Lab

## Part 10: Producer Acknowledgements, ISR, and `min.insync.replicas`

This document records the theoretical concepts discussed after the broker-failure experiment:

- `acks`
- Replication Factor
- ISR (In-Sync Replicas)
- `min.insync.replicas`
- How these concepts work together to provide durability

No additional experiment was performed for this section.

---

# 1. Example Kafka Cluster

Assume a partition has:

```text
P0

Broker 1 → Leader
Broker 2 → Follower
Broker 3 → Follower

ISR = {1,2,3}
```

A producer sends:

```json
{
  "order_id": "ORD-5001"
}
```

The important question is:

> When should Kafka tell the producer that the record has been successfully written?

That behavior is controlled primarily by the producer's `acks` setting.

---

# 2. `acks=0`

With:

```text
acks=0
```

the producer does not wait for an acknowledgement from Kafka.

Conceptually:

```text
Producer
   │
   │ message
   ▼
Leader
```

The producer essentially says:

> Send the record; I do not need Kafka to confirm the write.

### Characteristics

```text
Very low acknowledgement overhead
Very weak delivery/durability guarantee
```

This is generally used only when losing messages is acceptable.

---

# 3. `acks=1`

With:

```text
acks=1
```

the producer waits for the **leader** to acknowledge the record.

Conceptually:

```text
Producer
   │
   ▼
Broker 1 → Leader
   │
   ├── Broker 2 → Follower
   └── Broker 3 → Follower
```

The leader can acknowledge the producer after accepting the record.

The followers may not have replicated that record yet.

Therefore, a failure immediately after the leader acknowledgement but before follower replication can create a durability risk.

### Characteristics

```text
Lower latency than waiting for all ISR replicas
Stronger than acks=0
Weaker durability than acks=all
```

---

# 4. `acks=all`

With:

```text
acks=all
```

the producer asks Kafka to acknowledge the record only after the required in-sync replicas have accepted it.

For example:

```text
ISR = {1,2,3}
min.insync.replicas = 2
```

Conceptually:

```text
Producer
   │
   ▼
Broker 1 → Leader
   │
   ├── Broker 2 → ISR
   └── Broker 3 → ISR
```

The write can be acknowledged once the required ISR condition is satisfied.

This provides a stronger durability guarantee than `acks=1`.

---

# 5. Replication Factor

Replication factor answers:

> How many replicas of a partition are configured?

For example:

```text
Replication factor = 3
```

means:

```text
P0

Broker 1
Broker 2
Broker 3
```

There are three configured copies of the partition.

This does **not** mean all three are necessarily currently in sync.

That distinction is important.

---

# 6. ISR — In-Sync Replicas

ISR stands for:

```text
In-Sync Replicas
```

It represents the replicas that are sufficiently caught up with the leader to be considered in sync.

For example:

```text
Replicas = 1,2,3
ISR      = 1,2,3
```

All three replicas are currently in sync.

If Broker 3 falls behind:

```text
Replicas = 1,2,3
ISR      = 1,2
```

Broker 3 still exists as a replica, but it is temporarily outside the ISR.

---

# 7. What We Actually Observed During Broker Failure

Our `orders` topic had:

```text
Replication factor = 3
```

Before the failure:

```text
P1

Leader: 1
Replicas: 1,2,3
ISR: 1,2,3
```

We then stopped `kafka-1`.

Kafka elected Broker 2 as the new leader:

```text
P1

Leader: 2
Replicas: 1,2,3
ISR: 2,3
```

So:

```text
Replicas
    ↓
1,2,3

ISR
    ↓
2,3
```

This demonstrated that:

> A broker can remain a configured replica while temporarily being outside the ISR.

---

# 8. `min.insync.replicas`

`min.insync.replicas` specifies the minimum number of ISR replicas that must be available for a write using:

```text
acks=all
```

to succeed.

Example:

```text
Replication factor = 3

min.insync.replicas = 2
```

Initial state:

```text
ISR = {1,2,3}
```

There are 3 ISR replicas, so writes can succeed.

Now Broker 3 fails:

```text
ISR = {1,2}
```

There are still:

```text
2 ISR replicas
```

which satisfies:

```text
min.insync.replicas = 2
```

Writes can still succeed with `acks=all`.

If another broker fails:

```text
ISR = {1}
```

then:

```text
ISR count = 1
min.insync.replicas = 2
```

The requirement is no longer satisfied.

Kafka will not accept the `acks=all` write under that condition.

This prevents the producer from receiving an acknowledgement when the required replication level cannot be maintained.

---

# 9. Putting the Concepts Together

These concepts answer different questions.

## Replication Factor

```text
How many copies are configured?
```

Example:

```text
RF = 3
```

means three replicas.

---

## ISR

```text
Which replicas are currently sufficiently caught up?
```

Example:

```text
ISR = {1,2,3}
```

or during failure:

```text
ISR = {2,3}
```

---

## `min.insync.replicas`

```text
How many ISR replicas must be available
for an acks=all write?
```

Example:

```text
min.insync.replicas = 2
```

---

## `acks`

```text
When should the producer consider the
write successfully acknowledged?
```

Examples:

```text
acks=0
    ↓
Don't wait for acknowledgement

acks=1
    ↓
Leader acknowledgement

acks=all
    ↓
Required ISR replicas must acknowledge
```

---

# 10. Combined Mental Model

The concepts can be visualized as:

```text
              Replication Factor
                      │
               "How many copies?"
                      │
                      ▼
                  Replicas
                      │
               "Who's caught up?"
                      │
                      ▼
                    ISR
                      │
          "How many must be available?"
                      │
                      ▼
             min.insync.replicas
                      │
                      │
Producer ───────────► acks
          "When do I consider the
           write successful?"
```

A common durability-oriented configuration is:

```text
replication.factor = 3
min.insync.replicas = 2
acks = all
```

This provides a useful balance:

```text
Three configured copies
        +
At least two in-sync replicas required
        +
Producer waits for the required replication
condition
```

It can tolerate one replica being unavailable while still requiring a sufficiently replicated write before acknowledging it.

---

# 11. Important Distinction

Do not think:

```text
acks = number of followers
```

That is incorrect.

Instead:

```text
acks
    =
producer acknowledgement policy
```

while:

```text
ISR
    =
currently in-sync replicas
```

and:

```text
min.insync.replicas
    =
minimum ISR size required for a successful
acks=all write
```

These mechanisms work together, but they are not the same setting.

---

# 12. Kafka Concepts Covered in This Project

At this point, the hands-on Kafka fundamentals for the project have been covered.

### Cluster and architecture

- Kafka brokers
- Kafka cluster
- KRaft
- Controller quorum
- Node IDs
- Broker communication
- Advertised listeners

### Topics and partitions

- Topics
- Partition count
- Partition assignment
- Partition leaders
- Followers
- Replication factor
- ISR
- Leader election

### Producers

- Producing records
- Keys
- Key-based partitioning
- Partition selection
- `acks` concept
- Ordering

### Consumer groups

- Consumer groups
- Consumer membership
- Partition assignment
- Multiple consumers
- Consumer scaling
- Idle consumers
- Rebalancing

### Offsets and processing

- Offsets
- Committed offsets
- Log end offsets
- Consumer lag
- Consumer restart/resume
- At-least-once behavior
- Duplicate-processing concept

### Partition design

- Hot partitions
- Key cardinality
- Traffic skew
- Large key-space distribution
- Partition scalability
- Ordering vs distribution trade-off

### Failure handling

- Broker failure
- Leader failure
- Leader election
- ISR shrinking
- Continued writes after broker failure
- Broker recovery
- ISR recovery
- Replica recovery vs leadership

---

# 13. Project Status

The Kafka fundamentals phase is now complete.

We have intentionally avoided jumping directly into application code. Instead, the Kafka mechanics were demonstrated first using the command-line tools.

The next phase is to build the actual distributed order-processing application:

```text
                ┌──────────────┐
                │   Order API  │
                │    Python    │
                └──────┬───────┘
                       │
                       ▼
                ┌──────────────┐
                │    Kafka     │
                │    orders    │
                │ P0 P1 P2 P3  │
                └──────┬───────┘
                       │
             ┌─────────┼─────────┐
             ▼         ▼         ▼
          Worker 1  Worker 2  Worker 3
             │         │         │
             └─────────┼─────────┘
                       ▼
                  PostgreSQL
```

The application phase will turn the concepts we've already learned into a working system.

We will continue using the same approach:

```text
One step
   ↓
You implement it
   ↓
You show the result
   ↓
We understand what happened
   ↓
Next step
```

No large batch of steps will be given at once.
