# Distributed Order Processing --- Kafka Lab

## Part 2: Topic, Partitions, Replication, ISR and Broker Failure

This document records the first Kafka experiment performed after the
three-broker KRaft cluster was established.

The goal was to make the following concepts tangible:

-   Topic
-   Partition
-   Replication factor
-   Partition leader
-   Follower
-   Replica
-   ISR
-   KRaft controller leader
-   Broker failure
-   Partition leader election
-   Broker recovery
-   ISR recovery

------------------------------------------------------------------------

# 1. Starting Cluster

At the beginning of the experiment we had:

``` text
kafka-1 → Broker ID 1
kafka-2 → Broker ID 2
kafka-3 → Broker ID 3
```

All three were both:

``` text
broker + controller
```

The KRaft controller quorum had:

``` text
CurrentVoters = 1, 2, 3
```

The internal Kafka listener was:

``` text
kafka-1:19092
kafka-2:19092
kafka-3:19092
```

------------------------------------------------------------------------

# 2. Create the `orders` Topic

The target topic was deliberately chosen as:

``` text
Topic:              orders
Partitions:         4
Replication factor: 3
```

We created it from inside `kafka-2`:

``` bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-2:19092 \
  --create \
  --topic orders \
  --partitions 4 \
  --replication-factor 3
```

Kafka returned:

``` text
Created topic orders.
```

------------------------------------------------------------------------

# 3. Why Can the Topic Creation Command Use Any Broker?

The command used:

``` text
--bootstrap-server kafka-2:19092
```

This does **not** mean:

> Create the topic only on Broker 2.

It means:

> Use Broker 2 as the initial connection point to discover and
> communicate with the Kafka cluster.

The same operation could have been started through:

``` text
kafka-1:19092
```

or:

``` text
kafka-2:19092
```

or:

``` text
kafka-3:19092
```

The topic is a cluster-level resource.

Conceptually:

``` text
                 bootstrap
Client ───────────────► Broker 2
                          │
                          ▼
                    Kafka Cluster
                    /      |      \
                   /       |       \
              Broker 1  Broker 2  Broker 3
```

The bootstrap broker is simply the initial contact point.

------------------------------------------------------------------------

# 4. Why Did We Choose Four Partitions?

Four partitions were deliberately chosen for this learning project.

They are not a universal production recommendation.

Partitions primarily provide:

-   Parallelism
-   Per-partition ordering
-   Distribution of data across brokers
-   Consumer-group scaling

For example:

``` text
orders
├── P0
├── P1
├── P2
└── P3
```

With four consumers in one consumer group:

``` text
P0 → Consumer 1
P1 → Consumer 2
P2 → Consumer 3
P3 → Consumer 4
```

This gives four units of parallel processing.

With eight consumers:

``` text
P0 → Consumer 1
P1 → Consumer 2
P2 → Consumer 3
P3 → Consumer 4

Consumer 5 → idle
Consumer 6 → idle
Consumer 7 → idle
Consumer 8 → idle
```

Therefore:

> The number of partitions places an upper bound on the useful
> parallelism of a consumer group.

------------------------------------------------------------------------

# 5. How Partition Count Is Chosen in Real Systems

There is no single formula such as:

``` text
partitions = number of users × X
```

A production partition-count decision considers:

1.  Expected throughput
2.  Consumer processing capacity
3.  Required parallelism
4.  Ordering requirements
5.  Expected future scaling
6.  Broker resources
7.  Replication overhead
8.  Network and disk capacity
9.  Operational overhead
10. Desired headroom

For example, if a system receives approximately:

``` text
100 MB/s
```

and a consumer can reliably process:

``` text
10 MB/s
```

then roughly ten processing units may be required. The final partition
count would normally include headroom and be validated through
benchmarking.

More partitions are not automatically better.

More partitions mean more:

-   Metadata
-   Replication work
-   Log files
-   Consumer coordination
-   Broker management overhead

Partition count is therefore an architectural decision.

------------------------------------------------------------------------

# 6. Ordering and Partitions

Kafka guarantees ordering **within a partition**.

For example:

``` text
P0:

ORD-1
ORD-2
ORD-3
ORD-4
```

The records in P0 retain their partition order.

Kafka does not provide a global ordering guarantee across:

``` text
P0
P1
P2
P3
```

This becomes particularly important when using keys.

Later in this project we will use:

``` text
key = user_id
```

so records with the same key can consistently map to the same partition,
giving ordering for that key.

------------------------------------------------------------------------

# 7. Inspect the Topic

We described the topic with:

``` bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-2:19092 \
  --describe \
  --topic orders
```

The actual output was:

``` text
Topic: orders   TopicId: OhhVZN-3RAyOG-cSQ2Tawg PartitionCount: 4       ReplicationFactor: 3    Configs:
        Topic: orders   Partition: 0    Leader: 3       Replicas: 3,1,2 Isr: 3,1,2      Elr:    LastKnownElr:
        Topic: orders   Partition: 1    Leader: 1       Replicas: 1,2,3 Isr: 1,2,3      Elr:    LastKnownElr:
        Topic: orders   Partition: 2    Leader: 2       Replicas: 2,3,1 Isr: 2,3,1      Elr:    LastKnownElr:
        Topic: orders   Partition: 3    Leader: 1       Replicas: 1,3,2 Isr: 1,3,2      Elr:    LastKnownElr:
```

The important portion was:

``` text
P0 → Leader 3, Replicas 3,1,2, ISR 3,1,2
P1 → Leader 1, Replicas 1,2,3, ISR 1,2,3
P2 → Leader 2, Replicas 2,3,1, ISR 2,3,1
P3 → Leader 1, Replicas 1,3,2, ISR 1,3,2
```

------------------------------------------------------------------------

# 8. Understanding Replicas

Take P0:

``` text
Partition: 0
Leader: 3
Replicas: 3,1,2
```

This means P0 has copies assigned to:

``` text
Broker 3
Broker 1
Broker 2
```

Conceptually:

``` text
P0

Broker 3 → Leader
Broker 1 → Follower
Broker 2 → Follower
```

All three brokers contain a replica of the partition.

The leader is the replica currently responsible for normal client
operations for that partition.

------------------------------------------------------------------------

# 9. Understanding ISR

For P0:

``` text
ISR: 3,1,2
```

ISR means:

> In-Sync Replicas.

All three replicas were currently caught up.

Therefore:

``` text
Replication Factor = 3
ISR size            = 3
```

A replica can exist without being in the ISR if it has fallen behind or
is unavailable.

This distinction becomes visible during broker failure.

------------------------------------------------------------------------

# 10. Partition Leader vs KRaft Controller Leader

This is one of the most important distinctions in the project.

At one point, the KRaft controller leader was:

``` text
LeaderId: 2
```

But the partition leaders were:

``` text
P0 → Broker 3
P1 → Broker 1
P2 → Broker 2
P3 → Broker 1
```

Therefore:

``` text
KRaft controller leader
        ≠
partition leader
```

The KRaft controller leader manages cluster metadata and controller
operations.

A partition leader handles normal client operations for a specific
partition.

A Kafka cluster can therefore have:

``` text
1 KRaft controller leader
+
many partition leaders
```

------------------------------------------------------------------------

# 11. Failure Experiment --- Kill Broker 3

We deliberately selected Broker 3 because:

``` text
P0 → Leader = 3
```

The experiment therefore tested what happens when a partition leader
fails.

Before failure:

``` text
P0

Broker 3 → Leader
Broker 1 → Follower
Broker 2 → Follower
```

We stopped Broker 3 from the host:

``` bash
docker stop kafka-3
```

At that point:

``` text
kafka-1 → Up
kafka-2 → Up
kafka-3 → Stopped
```

------------------------------------------------------------------------

# 12. Observe the Topic After Broker Failure

After waiting several seconds, we ran:

``` bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-2:19092 \
  --describe \
  --topic orders
```

The resulting state was:

``` text
Topic: orders   TopicId: OhhVZN-3RAyOG-cSQ2Tawg PartitionCount: 4       ReplicationFactor: 3    Configs:
        Topic: orders   Partition: 0    Leader: 1       Replicas: 3,1,2 Isr: 1,2        Elr:    LastKnownElr:
        Topic: orders   Partition: 1    Leader: 1       Replicas: 1,2,3 Isr: 1,2        Elr:    LastKnownElr:
        Topic: orders   Partition: 2    Leader: 2       Replicas: 2,3,1 Isr: 2,1        Elr:    LastKnownElr:
        Topic: orders   Partition: 3    Leader: 1       Replicas: 1,3,2 Isr: 1,2        Elr:    LastKnownElr:
```

The key change was P0:

Before:

``` text
Leader: 3
ISR:    3,1,2
```

After:

``` text
Leader: 1
ISR:    1,2
```

------------------------------------------------------------------------

# 13. What Happened to P0?

The failure can be visualized as:

``` text
BEFORE

P0
│
├── Broker 3 → LEADER
├── Broker 1 → Follower
└── Broker 2 → Follower


        Broker 3 dies
              │
              ▼


AFTER

P0
│
├── Broker 3 → unavailable
├── Broker 1 → NEW LEADER
└── Broker 2 → Follower
```

Kafka automatically elected a new leader from the remaining in-sync
replicas.

This is the key practical lesson:

> Kafka replication is not merely storing extra copies. Replication
> enables continued partition availability when a broker fails.

------------------------------------------------------------------------

# 14. Replicas vs ISR During Failure

Notice that P0 still reported:

``` text
Replicas: 3,1,2
```

The replica assignment did not immediately change.

But:

``` text
ISR: 1,2
```

changed.

This means:

``` text
Broker 3
    ↓
Still assigned as a replica
    ↓
But currently unavailable
    ↓
Therefore not in ISR
```

So:

``` text
Replicas
    =
brokers assigned to hold the partition

ISR
    =
assigned replicas that are currently in sync
```

This distinction is fundamental.

------------------------------------------------------------------------

# 15. Inspect the KRaft Quorum During Failure

While Broker 3 was stopped, we ran:

``` bash
/opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka-2:19092 \
  describe --status
```

Observed:

``` text
ClusterId:              5L6g3nShT-eMCtK--X86sw
LeaderId:               1
LeaderEpoch:            7
HighWatermark:          3494
MaxFollowerLag:         377
MaxFollowerLagTimeMs:   188581
CurrentVoters:          [{"id": 1, "directoryId": null, "endpoints": ["CONTROLLER://kafka-1:9093"]}, {"id": 2, "directoryId": null, "endpoints": ["CONTROLLER://kafka-2:9093"]}, {"id": 3, "directoryId": null, "endpoints": ["CONTROLLER://kafka-3:9093"]}]
CurrentObservers:       []
```

The important observations were:

``` text
KRaft Leader before failure → 2
KRaft Leader after failure  → 1
```

So the controller leadership also changed.

However:

``` text
CurrentVoters = 1,2,3
```

still represents the configured controller quorum members.

With node 3 unavailable, nodes 1 and 2 still form a majority of a
three-node quorum:

``` text
2 / 3 = majority
```

Therefore the KRaft controller quorum can continue operating.

------------------------------------------------------------------------

# 16. Two Different Failover Events

The experiment demonstrated two independent types of leadership:

``` text
Before:

KRaft controller leader → Broker 2
P0 partition leader     → Broker 3
```

After Broker 3 failed:

``` text
KRaft controller leader → Broker 1
P0 partition leader     → Broker 1
```

The fact that both ended up on Broker 1 is coincidental.

They are separate mechanisms.

The important distinction is:

``` text
KRaft controller leadership
        ↓
cluster metadata management

Partition leadership
        ↓
client operations for a particular partition
```

------------------------------------------------------------------------

# 17. Recover Broker 3

We restarted the failed broker:

``` bash
docker start kafka-3
```

After waiting approximately 10--15 seconds, we inspected the topic
again:

``` bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-2:19092 \
  --describe \
  --topic orders
```

The observed result was:

``` text
Topic: orders   TopicId: OhhVZN-3RAyOG-cSQ2Tawg PartitionCount: 4       ReplicationFactor: 3    Configs:
        Topic: orders   Partition: 0    Leader: 1       Replicas: 3,1,2 Isr: 1,2,3      Elr:    LastKnownElr:
        Topic: orders   Partition: 1    Leader: 1       Replicas: 1,2,3 Isr: 1,2,3      Elr:    LastKnownElr:
        Topic: orders   Partition: 2    Leader: 2       Replicas: 2,3,1 Isr: 2,1,3      Elr:    LastKnownElr:
        Topic: orders   Partition: 3    Leader: 1       Replicas: 1,3,2 Isr: 1,2,3      Elr:    LastKnownElr:
```

The important P0 transition was:

``` text
During failure:

Leader: 1
ISR:    1,2
```

After recovery:

``` text
Leader: 1
ISR:    1,2,3
```

Broker 3 automatically caught up and rejoined the ISR.

------------------------------------------------------------------------

# 18. Why Didn't Broker 3 Become Leader Again?

When Broker 3 returned, Kafka did not need to move leadership back to
it.

The state became:

``` text
P0

Broker 1 → Leader
Broker 2 → Follower
Broker 3 → Follower

ISR = 1,2,3
```

Broker 3's job was first to:

``` text
return
  ↓
catch up
  ↓
become in-sync
  ↓
rejoin ISR
```

There was no requirement to restore the exact old leader.

This demonstrates:

> Being in the ISR does not mean being the leader.

A fully synchronized replica can remain a follower.

------------------------------------------------------------------------

# 19. Final State of the Topic

After Broker 3 recovered:

``` text
P0 → Leader 1, Replicas 3,1,2, ISR 1,2,3
P1 → Leader 1, Replicas 1,2,3, ISR 1,2,3
P2 → Leader 2, Replicas 2,3,1, ISR 2,1,3
P3 → Leader 1, Replicas 1,3,2, ISR 1,2,3
```

The cluster returned to:

``` text
Replication Factor = 3
ISR size            = 3
```

for every partition.

------------------------------------------------------------------------

# 20. Key Lessons From Experiment 1

By the end of this experiment, the following concepts were observed
directly rather than only studied theoretically.

## Broker

A Kafka server/node that stores and serves Kafka data.

``` text
Broker 1
Broker 2
Broker 3
```

## Controller

A node participating in KRaft metadata management.

Our nodes are both:

``` text
broker + controller
```

## KRaft controller leader

The current leader of the controller quorum.

This is different from partition leadership.

## Topic

A logical category of Kafka records.

Our topic:

``` text
orders
```

## Partition

An ordered log within a topic.

Our topic has:

``` text
P0
P1
P2
P3
```

## Replica

A copy of a partition stored on a broker.

With:

``` text
ReplicationFactor = 3
```

each partition has three assigned replicas.

## Leader

The replica currently serving normal client operations for that
partition.

Each partition has one leader.

## Follower

A replica that is not currently the leader.

## ISR

In-Sync Replicas.

Replicas that are currently caught up sufficiently to be considered in
sync.

## Leader election

When a partition leader fails, Kafka can select another eligible in-sync
replica as leader.

## Recovery

When a failed broker returns, its replicas can catch up and rejoin the
ISR.

------------------------------------------------------------------------

# 21. Current Mental Model

At this stage, the system can be pictured as:

``` text
                         Kafka Cluster
                              │
            ┌─────────────────┼─────────────────┐
            │                 │                 │
        Broker 1          Broker 2          Broker 3
        Controller        Controller        Controller
            │                 │                 │
            └─────────────────┼─────────────────┘
                              │
                         orders topic
                              │
        ┌─────────────────────┼─────────────────────┐
        │                     │                     │
       P0                    P1                    P2 ... P3
        │                     │                     │
   ┌────┼────┐           ┌────┼────┐           replicas
   │    │    │           │    │    │
   B1   B2   B3           B1   B2   B3
   │
   └── one leader
       + followers
       + ISR
```

The next phase will introduce actual Kafka records and producers.

The first record will be an order such as:

``` json
{
  "order_id": "ORD-1001",
  "user_id": "USER-42",
  "product": "laptop",
  "amount": 75000
}
```

We will first use Kafka's console producer so that the Kafka client
library does not hide the mechanics from us. After that we will build
the Python producer.
