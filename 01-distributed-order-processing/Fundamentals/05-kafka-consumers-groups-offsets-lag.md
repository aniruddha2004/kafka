# Distributed Order Processing --- Kafka Lab

## Part 5: Consumers, Consumer Groups, Offsets, and Consumer Lag

This document records the first hands-on consumer-side experiments for
the `orders` topic.

The goal was to understand:

-   Kafka consumers
-   Producer → Kafka → Consumer flow
-   Why consuming a record does not delete it
-   `--from-beginning`
-   Consumer groups
-   Group offsets
-   Current offset
-   Log-end offset
-   Consumer lag
-   Resuming from committed offsets
-   Consumer recovery after being stopped

The multi-consumer/rebalancing experiment is **not included yet**. It is
the next experiment.

------------------------------------------------------------------------

# 1. Starting Point

The Kafka cluster consists of:

``` text
kafka-1 → Broker ID 1
kafka-2 → Broker ID 2
kafka-3 → Broker ID 3
```

The `orders` topic has:

``` text
Partitions:         4
Replication factor: 3
```

The topic currently contains multiple records produced during the
earlier experiments.

------------------------------------------------------------------------

# 2. Producer → Kafka → Consumer

Until this point, most experiments had focused on:

``` text
Producer
   ↓
Kafka
```

We now added the consumer:

``` text
Producer
   │
   ▼
 Kafka
   │
   ▼
Consumer
```

The first consumer was started using:

``` bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders
```

Notice that this command did **not** contain:

``` text
--from-beginning
```

The consumer therefore did not simply replay the entire topic from its
earliest record.

The consumer waited for records available to its current consumption
position.

------------------------------------------------------------------------

# 3. Producing a New Order

While the consumer was running, a producer was started in another
terminal:

``` bash
/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders
```

The following order was produced:

``` json
{
  "order_id":"ORD-2001",
  "user_id":"USER-200",
  "product":"laptop",
  "amount":85000
}
```

The consumer immediately displayed:

``` json
{
  "order_id":"ORD-2001",
  "user_id":"USER-200",
  "product":"laptop",
  "amount":85000
}
```

This demonstrated the basic live data flow:

``` text
Producer
   │
   │ ORD-2001
   ▼
Kafka
   │
   │ record becomes available
   ▼
Consumer
```

The consumer was actively reading records from Kafka.

------------------------------------------------------------------------

# 4. A Consumer Does Not Delete a Kafka Record

A very important property of Kafka is that reading a record does not
automatically delete it.

To demonstrate this, the original consumer was stopped using:

``` text
Ctrl+C
```

Then a new consumer was started from the beginning:

``` bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --from-beginning \
  --property print.partition=true \
  --property print.offset=true \
  --max-messages 1
```

The first record returned was:

``` text
Partition:2     Offset:0        {"order_id":"ORD-1002","user_id":"USER-1","product":"phone","amount":50000}
```

This was expected because:

``` text
--from-beginning
```

instructed the consumer to start from the earliest available records.

------------------------------------------------------------------------

# 5. Finding ORD-2001 Again

We then consumed up to 20 records:

``` bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --from-beginning \
  --property print.partition=true \
  --property print.offset=true \
  --max-messages 20
```

The output eventually contained:

``` text
Partition:3     Offset:4        {"order_id":"ORD-2001","user_id":"USER-200","product":"laptop","amount":85000}
```

Therefore the same record that had already been consumed by the first
consumer was still present in Kafka.

The important model is:

``` text
Consumer reads record
        ↓
Record remains in Kafka
        ↓
Another consumer can read it
```

Kafka records are retained according to the topic's retention policy
rather than being removed simply because a consumer read them.

------------------------------------------------------------------------

# 6. Kafka Is Not a Traditional Destructive Queue

A simplified traditional destructive queue model is:

``` text
Queue
  ↓
Consumer receives message
  ↓
Message removed
```

Kafka is different:

``` text
Kafka log
    ↓
Consumer reads record
    ↓
Record remains in log
    ↓
Consumer tracks its position
```

This distinction is fundamental to understanding Kafka.

It allows different consumer groups to independently process the same
Kafka records.

For example:

``` text
orders topic
      │
      ├── order-workers
      │
      ├── analytics
      │
      └── fraud-detection
```

Each consumer group can maintain its own position in the same topic.

------------------------------------------------------------------------

# 7. Create a Consumer Group

We then introduced the first consumer group:

``` text
order-workers
```

The consumer was started with:

``` bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --group order-workers \
  --from-beginning \
  --property print.partition=true \
  --property print.offset=true
```

The important option was:

``` text
--group order-workers
```

This creates or joins the consumer group:

``` text
order-workers
```

At this point there was only one consumer in the group.

Conceptually:

``` text
order-workers
      │
      ▼
 Consumer 1
      │
      ├── P0
      ├── P1
      ├── P2
      └── P3
```

Because there was only one consumer, it could consume records from all
partitions.

------------------------------------------------------------------------

# 8. What the Single Consumer Consumed

The consumer received records from the topic, including:

``` text
Partition:1     Offset:0        ORD-1011
Partition:1     Offset:1        ORD-1013
Partition:1     Offset:2        ORD-1015

Partition:3     Offset:0        ORD-1001
Partition:3     Offset:1        ORD-1010
Partition:3     Offset:2        ORD-1012
Partition:3     Offset:3        ORD-1014
Partition:3     Offset:4        ORD-2001

Partition:2     Offset:0        ORD-1002
...
Partition:2     Offset:11       ORDER-5
```

Partition 0 currently had no records.

The important point was not the exact display order, but that one
consumer group member could consume from all available partitions.

------------------------------------------------------------------------

# 9. Inspect the Consumer Group

After stopping the consumer with:

``` text
Ctrl+C
```

we waited for it to leave the group.

Then we inspected the group:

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
order-workers   orders          1          3               3               0               -               -               -
order-workers   orders          2          12              12              0               -               -               -
order-workers   orders          3          5               5               0               -               -               -
```

This output introduced the most important consumer-side metrics.

------------------------------------------------------------------------

# 10. `CURRENT-OFFSET`

For Partition 2, the group reported:

``` text
CURRENT-OFFSET = 12
```

However, the last record in the partition was:

``` text
Offset 11
```

This is not a contradiction.

A consumer group's committed offset represents the **next offset to
consume**, not the offset of the last successfully consumed record.

Therefore:

``` text
P2

Offset 0
Offset 1
Offset 2
...
Offset 11  ← last consumed record
             │
             ▼
       Current Offset = 12
```

Likewise, Partition 3 contained records through:

``` text
Offset 4
```

and the group reported:

``` text
CURRENT-OFFSET = 5
```

So:

``` text
Last consumed offset = 4
Next offset           = 5
```

This is an important Kafka convention.

------------------------------------------------------------------------

# 11. `LOG-END-OFFSET`

For Partition 2:

``` text
CURRENT-OFFSET = 12
LOG-END-OFFSET = 12
```

The records currently present were:

``` text
Offset 0
Offset 1
...
Offset 11
```

Therefore the next record would receive:

``` text
Offset 12
```

So:

``` text
LOG-END-OFFSET = 12
```

means the partition's current end position is 12.

It does not mean there is already a record at offset 12.

------------------------------------------------------------------------

# 12. `LAG`

The group reported:

``` text
LAG = 0
```

for every partition.

Conceptually:

``` text
LAG = LOG-END-OFFSET - CURRENT-OFFSET
```

For Partition 2:

``` text
12 - 12 = 0
```

For Partition 3:

``` text
5 - 5 = 0
```

Therefore:

``` text
order-workers
       ↓
caught up with Kafka
       ↓
lag = 0
```

------------------------------------------------------------------------

# 13. No Active Members Does Not Mean the Group Is Gone

The output contained:

``` text
Consumer group 'order-workers' has no active members.
```

This happened because the consumer had been stopped.

There is an important distinction between:

``` text
Consumer group exists
```

and:

``` text
Consumer currently running
```

Our state was:

``` text
order-workers
      │
      ├── Group exists
      │
      └── Active members = 0
```

The committed offsets remained available even though there was no
running consumer.

This allows the group to restart later and continue from its stored
positions.

------------------------------------------------------------------------

# 14. Creating Consumer Lag

We then intentionally stopped the consumer and produced five additional
orders.

The producer was:

``` bash
/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders
```

We produced:

``` json
{"order_id":"ORD-3001","user_id":"USER-301","product":"laptop","amount":70000}
```

``` json
{"order_id":"ORD-3002","user_id":"USER-302","product":"phone","amount":40000}
```

``` json
{"order_id":"ORD-3003","user_id":"USER-303","product":"monitor","amount":20000}
```

``` json
{"order_id":"ORD-3004","user_id":"USER-304","product":"keyboard","amount":4000}
```

``` json
{"order_id":"ORD-3005","user_id":"USER-305","product":"mouse","amount":2000}
```

The consumer remained stopped.

All five records landed on Partition 3.

Before the new messages:

``` text
P3

CURRENT-OFFSET = 5
LOG-END-OFFSET = 5
LAG = 0
```

After producing the five records:

``` text
P3

Offset 5 → ORD-3001
Offset 6 → ORD-3002
Offset 7 → ORD-3003
Offset 8 → ORD-3004
Offset 9 → ORD-3005
```

The group state became:

``` text
CURRENT-OFFSET = 5
LOG-END-OFFSET = 10
LAG = 5
```

The actual output was:

``` text
Consumer group 'order-workers' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
order-workers   orders          0          0               0               0               -               -               -
order-workers   orders          1          3               3               0               -               -               -
order-workers   orders          2          12              12              0               -               -               -
order-workers   orders          3          5               10              5               -               -               -
```

------------------------------------------------------------------------

# 15. Visualizing Consumer Lag

The state of Partition 3 could be visualized as:

``` text
Partition 3

Already consumed
─────────────────────────────────────

Offset 0
Offset 1
Offset 2
Offset 3
Offset 4

        Current Offset = 5
                │
                │
                │ consumer stopped
                │
────────────────┼─────────────────────

Offset 5 → ORD-3001   ← lag
Offset 6 → ORD-3002   ← lag
Offset 7 → ORD-3003   ← lag
Offset 8 → ORD-3004   ← lag
Offset 9 → ORD-3005   ← lag

        Log End Offset = 10
```

Therefore:

``` text
Lag = 10 - 5 = 5
```

This is exactly what consumer lag means.

------------------------------------------------------------------------

# 16. Production Interpretation of Lag

A real system might look like:

``` text
Order API
    │
    │ 10,000 orders/sec
    ▼
 Kafka
    │
    │ 8,000 orders/sec
    ▼
 Workers
```

The producer is faster than the consumer.

Therefore:

``` text
Producer rate > Consumer processing rate
                  ↓
              backlog grows
                  ↓
              consumer lag ↑
```

Kafka monitoring systems therefore track consumer lag closely.

Lag can indicate:

-   Slow consumers
-   Insufficient consumer capacity
-   Hot partitions
-   Expensive processing
-   Downstream database bottlenecks
-   Consumer failures

------------------------------------------------------------------------

# 17. Recovering From Lag

We restarted the consumer group using:

``` bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-2:19092 \
  --topic orders \
  --group order-workers \
  --property print.partition=true \
  --property print.offset=true
```

Notice that we did **not** use:

``` text
--from-beginning
```

The group already had committed offsets.

The consumer therefore resumed from the group's existing position.

It received:

``` text
Partition:3     Offset:5        {"order_id":"ORD-3001","user_id":"USER-301","product":"laptop","amount":70000}
Partition:3     Offset:6        {"order_id":"ORD-3002","user_id":"USER-302","product":"phone","amount":40000}
Partition:3     Offset:7        {"order_id":"ORD-3003","user_id":"USER-303","product":"monitor","amount":20000}
Partition:3     Offset:8        {"order_id":"ORD-3004","user_id":"USER-304","product":"keyboard","amount":4000}
Partition:3     Offset:9        {"order_id":"ORD-3005","user_id":"USER-305","product":"mouse","amount":2000}
```

This demonstrated that the consumer resumed exactly from:

``` text
P3 Offset 5
```

rather than starting from offset 0.

------------------------------------------------------------------------

# 18. Final Group State

After processing the five backlog records, the consumer was stopped
again.

We inspected the group:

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
order-workers   orders          1          3               3               0               -               -               -
order-workers   orders          2          12              12              0               -               -               -
order-workers   orders          3          10              10              0               -               -               -
```

The important change was:

``` text
Before recovery:

P3
CURRENT = 5
LOG-END = 10
LAG = 5
```

After recovery:

``` text
P3
CURRENT = 10
LOG-END = 10
LAG = 0
```

------------------------------------------------------------------------

# 19. Complete Lag Lifecycle

We have now experimentally demonstrated:

``` text
                Consumer running
                      │
                      ▼
                CURRENT = 5
                LOG-END = 5
                LAG = 0
                      │
                      │ consumer stopped
                      ▼
                New messages arrive
                      │
                      ▼
                CURRENT = 5
                LOG-END = 10
                LAG = 5
                      │
                      │ consumer restarts
                      ▼
             Consumer resumes at 5
                      │
                      ▼
             Processes offsets 5-9
                      │
                      ▼
                CURRENT = 10
                LOG-END = 10
                LAG = 0
```

This is one of the most important operational behaviors to understand
when running Kafka in production.

------------------------------------------------------------------------

# 20. Current Mental Model

At this stage, our consumer-side model is:

``` text
                     Kafka
                       │
                  ┌────┴────┐
                  │ Topic   │
                  │ orders  │
                  └────┬────┘
                       │
               ┌───────┼───────┐
               ▼       ▼       ▼
              P1      P2      P3
               │       │       │
               │       │       │
               └───────┼───────┘
                       │
                       ▼
                Consumer Group
                 order-workers
                       │
                       ▼
                   Consumer
                       │
                       ▼
                committed offsets
                       │
                       ▼
                    lag
```

The key relationship is:

``` text
Kafka partition
      │
      ├── Log-end offset
      │
      └── Consumer group's committed offset
                  │
                  ▼
                 Lag
```

------------------------------------------------------------------------

# 21. Concepts We Have Now Covered

### Consumer

Reads records from Kafka partitions.

### `--from-beginning`

Requests consumption from the earliest available records rather than
starting at the group's current position.

### Consumer group

A named group of consumers that collectively consume a topic.

### Group offsets

Kafka stores the group's progress for each partition.

### Current offset

The next offset the group has committed as its consumption position.

### Log-end offset

The current end position of the partition.

### Consumer lag

The difference between the log end and the group's committed position.

### Consumer recovery

A restarted consumer can continue from the group's stored offsets.

### Kafka record retention

Records are not deleted merely because a consumer reads them.

------------------------------------------------------------------------

# 22. Next Experiment --- Multiple Consumers and Rebalancing

The next experiment will extend:

``` text
order-workers
      │
      └── Consumer 1
```

into:

``` text
order-workers
      │
      ├── Consumer 1
      └── Consumer 2
```

We will observe Kafka redistribute:

``` text
P0
P1
P2
P3
```

between the two consumers.

This will introduce:

-   Consumer membership
-   Partition assignment
-   Consumer rebalancing
-   Work sharing
-   Why one partition cannot be actively processed by two consumers in
    the same group simultaneously
-   The relationship between consumer count and partition count

**That experiment is deliberately left out of this document and will be
covered separately.**
