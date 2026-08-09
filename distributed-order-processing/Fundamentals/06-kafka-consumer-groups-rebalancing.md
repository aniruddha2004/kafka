# Distributed Order Processing --- Kafka Lab

## Part 6: Consumer Groups, Partition Assignment, Rebalancing, and Failure Recovery

This document records the hands-on experiments demonstrating how Kafka
consumer groups distribute partitions among consumers and recover when a
consumer leaves or fails.

The experiments use:

``` text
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

The goal is to understand:

-   Consumer groups
-   Consumer group members
-   Partition assignment
-   Work sharing
-   Consumer IDs
-   Rebalancing
-   Consumer failure
-   Partition reassignment
-   Processing after reassignment
-   Same-group load balancing vs different-group independent consumption

The experiments below use the actual results observed in the lab.

------------------------------------------------------------------------

# 1. Starting Point

The `orders` topic has four partitions:

``` text
P0
P1
P2
P3
```

The consumer group is:

``` text
order-workers
```

Before introducing multiple consumers, the group had one consumer.

Conceptually:

``` text
orders
 ├── P0
 ├── P1
 ├── P2
 └── P3
       │
       ▼
order-workers
       │
       ▼
   Consumer 1
```

A single consumer in a group can be assigned all four partitions.

------------------------------------------------------------------------

# 2. Two Consumers in One Consumer Group

We started the first consumer using:

``` bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --group order-workers \
  --property print.partition=true \
  --property print.offset=true
```

A second terminal was opened and another consumer was started with the
exact same group:

``` bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --group order-workers \
  --property print.partition=true \
  --property print.offset=true
```

The critical part was:

``` text
--group order-workers
```

Both processes therefore belonged to the same consumer group.

Kafka detected that the group membership changed and redistributed the
partitions.

------------------------------------------------------------------------

# 3. Actual Two-Consumer Assignment

We inspected the group using:

``` bash
/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-2:19092 \
  --describe \
  --group order-workers
```

The actual output was:

``` text
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                           HOST            CLIENT-ID
order-workers   orders          2          12              12              0               console-consumer-c20cca03-5645-40be-b662-ff616b396ce6 /10.89.2.9      console-consumer
order-workers   orders          3          10              10              0               console-consumer-c20cca03-5645-40be-b662-ff616b396ce6 /10.89.2.9      console-consumer
order-workers   orders          0          0               0               0               console-consumer-4d3bb992-a1b7-4195-954e-bdfcc0dd0726 /10.89.2.9      console-consumer
order-workers   orders          1          3               3               0               console-consumer-4d3bb992-a1b7-4195-954e-bdfcc0dd0726 /10.89.2.9      console-consumer
```

This shows:

``` text
Consumer A:
    P2
    P3

Consumer B:
    P0
    P1
```

The assignment can be represented as:

``` text
                  order-workers
                       │
              ┌────────┴────────┐
              │                 │
          Consumer A        Consumer B
              │                 │
           ┌──┴──┐           ┌──┴──┐
           P2    P3           P0    P1
```

The exact assignment is determined by Kafka's group assignment mechanism
and can differ in other runs. The important property is that the four
partitions were distributed across the two consumers.

------------------------------------------------------------------------

# 4. The Core Consumer-Group Rule

Within a consumer group:

> A partition is assigned to at most one active consumer at a time.

Therefore, with:

``` text
4 partitions
2 consumers
```

Kafka can distribute the work approximately as:

``` text
Consumer A → 2 partitions
Consumer B → 2 partitions
```

For example:

``` text
C1 → P0, P2
C2 → P1, P3
```

or:

``` text
C1 → P2, P3
C2 → P0, P1
```

The exact assignment is not something application code should assume.

------------------------------------------------------------------------

# 5. Same Consumer Group Means Load Balancing

When two consumers belong to:

``` text
order-workers
```

Kafka treats them as workers in the same logical processing group.

Conceptually:

``` text
orders
  │
  ├── P0 ──→ Consumer A
  ├── P1 ──→ Consumer B
  ├── P2 ──→ Consumer A
  └── P3 ──→ Consumer B
```

A record from P2 is processed by the consumer currently assigned P2.

The same record is not simultaneously delivered to both consumers merely
because both belong to the group.

This is how Kafka provides horizontal work sharing.

------------------------------------------------------------------------

# 6. Same Group vs Different Groups

This distinction is extremely important.

## Same group

``` text
order-workers
    ├── Consumer A
    └── Consumer B
```

Partitions are divided between the consumers.

This is:

``` text
Same group
    ↓
Load balancing
```

## Different groups

Suppose we create:

``` text
order-workers
analytics
```

Then both groups can independently consume the same topic:

``` text
                    orders
                      │
             ┌────────┴────────┐
             │                 │
             ▼                 ▼
       order-workers       analytics
             │                 │
          P0-P3             P0-P3
```

This is:

``` text
Different groups
      ↓
Independent consumption
```

For example:

``` text
order-workers
    → processes orders

analytics
    → calculates analytics
```

Both can process the same Kafka records independently.

------------------------------------------------------------------------

# 7. Consumer IDs

The group inspection showed two different consumer IDs:

``` text
console-consumer-c20cca03-5645-40be-b662-ff616b396ce6
```

and:

``` text
console-consumer-4d3bb992-a1b7-4195-954e-bdfcc0dd0726
```

These represent two different consumer instances.

Kafka uses the consumer membership information to track which consumers
currently belong to the group and which partitions are assigned to them.

Conceptually:

``` text
order-workers
       │
       ├── Member A
       │      ├── P2
       │      └── P3
       │
       └── Member B
              ├── P0
              └── P1
```

The `CLIENT-ID` in the output was:

``` text
console-consumer
```

for both processes.

The `CONSUMER-ID` values were different because they were different
group members.

------------------------------------------------------------------------

# 8. Consumer Failure Experiment

The next experiment demonstrated failure recovery.

Initially:

``` text
Consumer A → P2, P3
Consumer B → P0, P1
```

We stopped one consumer using:

``` text
Ctrl+C
```

The remaining consumer initially owned only its original partitions.

Kafka detected the change in group membership.

This triggered a:

# Rebalance

A rebalance is the process in which Kafka redistributes partition
ownership among the currently active members of a consumer group.

After the failed/stopped consumer left, only one consumer remained.

Therefore the remaining consumer eventually owned:

``` text
P0
P1
P2
P3
```

The resulting state was:

``` text
                  order-workers
                       │
                  Consumer A
                       │
              ┌────────┼────────┐
              │        │        │
             P0       P1       P2       P3
```

The partitions that had belonged to the stopped consumer were reassigned
to the surviving consumer.

------------------------------------------------------------------------

# 9. Why the Consumer Initially Processed Zero Messages

After the rebalance, the consumer was running but there were no new
records waiting beyond its committed offsets.

The consumer was stopped and restarted during the experiment, producing:

``` text
Processed a total of 0 messages
```

This is expected.

A rebalance changes:

``` text
Partition ownership
```

It does not mean:

``` text
All historical records are automatically replayed
```

These are two separate concepts.

``` text
Partition assignment
        ≠
Message delivery
```

If the consumer is assigned a partition and its committed offset is
already caught up with the log end, there is nothing new to consume.

------------------------------------------------------------------------

# 10. Producing New Records After the Rebalance

Once the surviving consumer owned all four partitions, we started a
producer:

``` bash
/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders
```

Four records were produced:

``` json
{"order_id":"ORD-4001","user_id":"USER-401","product":"laptop","amount":70000}
```

``` json
{"order_id":"ORD-4002","user_id":"USER-402","product":"phone","amount":40000}
```

``` json
{"order_id":"ORD-4003","user_id":"USER-403","product":"monitor","amount":20000}
```

``` json
{"order_id":"ORD-4004","user_id":"USER-404","product":"keyboard","amount":4000}
```

No key was provided to the console producer.

All four records happened to land on Partition 1.

The resulting records were:

``` text
Partition 1

Offset 3 → ORD-4001
Offset 4 → ORD-4002
Offset 5 → ORD-4003
Offset 6 → ORD-4004
```

------------------------------------------------------------------------

# 11. The Surviving Consumer Processes the Records

The surviving consumer was responsible for all partitions after the
rebalance.

Therefore it also owned Partition 1.

It received:

``` text
Partition:1     Offset:3     {"order_id":"ORD-4001","user_id":"USER-401","product":"laptop","amount":70000}

Partition:1     Offset:4     {"order_id":"ORD-4002","user_id":"USER-402","product":"phone","amount":40000}

Partition:1     Offset:5     {"order_id":"ORD-4003","user_id":"USER-403","product":"monitor","amount":20000}

Partition:1     Offset:6     {"order_id":"ORD-4004","user_id":"USER-404","product":"keyboard","amount":4000}
```

This connected partition ownership directly to processing:

``` text
P1
 │
 │ assigned to surviving consumer
 ▼
Consumer
 │
 ├── ORD-4001
 ├── ORD-4002
 ├── ORD-4003
 └── ORD-4004
```

------------------------------------------------------------------------

# 12. Final Consumer Group State

After processing the four records, the consumer was stopped.

We then ran:

``` bash
/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-2:19092 \
  --describe \
  --group order-workers
```

The actual output was:

``` text
Consumer group 'order-workers' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
order-workers   orders          0          0               0               0               -               -               -
order-workers   orders          1          7               7               0               -               -               -
order-workers   orders          2          12              12              0               -               -               -
order-workers   orders          3          10              10              0               -               -               -
```

For Partition 1, before the four messages:

``` text
CURRENT-OFFSET = 3
LOG-END-OFFSET = 3
LAG = 0
```

Four new messages were added:

``` text
Offset 3 → ORD-4001
Offset 4 → ORD-4002
Offset 5 → ORD-4003
Offset 6 → ORD-4004
```

Therefore:

``` text
LOG-END-OFFSET = 7
```

After processing the records:

``` text
CURRENT-OFFSET = 7
```

So:

``` text
LAG = 7 - 7 = 0
```

The group had completely caught up again.

------------------------------------------------------------------------

# 13. Complete Failure-Recovery Flow

The complete experiment can be represented as:

``` text
                  4 partitions
                       │
                       ▼
                2 consumers
                       │
             ┌─────────┴─────────┐
             ▼                   ▼
        Consumer A          Consumer B
         P2, P3              P0, P1
             │                   │
             └─────────┬─────────┘
                       │
                Consumer B stops
                       │
                       ▼
                  REBALANCE
                       │
                       ▼
                Consumer A
              P0, P1, P2, P3
                       │
                       │
                  new records
                       │
                       ▼
                 P1 receives:
              ORD-4001...4004
                       │
                       ▼
                Consumer A
                 processes
                       │
                       ▼
                    Lag = 0
```

------------------------------------------------------------------------

# 14. Important Rules Learned

## Rule 1 --- Consumers in the same group share work

``` text
Same group
    ↓
Partitions distributed among consumers
```

## Rule 2 --- One partition has one active owner within a group

``` text
P1 → Consumer A
```

not:

``` text
P1 → Consumer A + Consumer B
```

at the same time within the same group.

## Rule 3 --- More consumers can increase parallelism

With four partitions:

``` text
1 consumer → up to 1 active processing stream
2 consumers → up to 2
4 consumers → up to 4
```

This will be tested explicitly later.

## Rule 4 --- More consumers than partitions cannot create additional partition-level parallelism

With:

``` text
4 partitions
8 consumers
```

at least four consumers must be idle because there are only four
partitions to assign.

## Rule 5 --- Consumer membership changes trigger rebalancing

A consumer joining or leaving the group can cause Kafka to redistribute
partitions.

## Rule 6 --- Rebalancing is not message replay

A rebalance changes partition ownership.

It does not inherently mean every historical record is consumed again.

## Rule 7 --- Committed offsets survive consumer failure

When the consumer restarts or another consumer takes over a partition,
the group can resume from its committed offset.

------------------------------------------------------------------------

# 15. Current Mental Model

At this stage, the consumer side of the project looks like:

``` text
                         Kafka Cluster
                              │
                         orders topic
                              │
              ┌───────────────┼───────────────┐
              │               │               │
             P0              P1              P2 ... P3
              │               │               │
              └───────────────┼───────────────┘
                              │
                        order-workers
                              │
                 ┌────────────┴────────────┐
                 │                         │
            Consumer A               Consumer B
                 │                         │
          assigned partitions        assigned partitions
                 │                         │
                 └────────────┬────────────┘
                              │
                         rebalancing
                              │
                       failure recovery
```

We have now moved from simply understanding:

``` text
Kafka stores messages
```

to understanding:

``` text
Kafka distributes partition work
        ↓
Consumers form groups
        ↓
Partitions are assigned to group members
        ↓
Membership changes trigger rebalancing
        ↓
Failed consumers' partitions can be reassigned
        ↓
Processing resumes from committed offsets
```

------------------------------------------------------------------------

# 16. Next Experiment

The next experiment will focus on the relationship between:

``` text
Partitions
     ↕
Consumers
     ↕
Parallelism
```

We will deliberately test:

``` text
1 consumer
2 consumers
4 consumers
5+ consumers
```

against our four-partition `orders` topic.

This will make the practical scaling limit very obvious:

``` text
4 partitions
        ↓
maximum partition-level parallelism = 4
```

We will then connect this to the design question:

> How do you decide the number of partitions for a real Kafka topic?
