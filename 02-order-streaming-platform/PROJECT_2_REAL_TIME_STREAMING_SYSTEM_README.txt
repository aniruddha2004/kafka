PROJECT 2 — REAL-TIME STREAMING SYSTEM

Kafka-only hands-on streaming project

OVERVIEW

This project moves from using Kafka primarily as message transport into
using Kafka as an event-streaming platform.

Project 1: Producer -> Kafka -> Worker -> PostgreSQL

Project 2: Event Producer | v user-events | v Quix Streams / | / | v v v
purchases users products | | | v v v purchase user product counts
activity activity

No PostgreSQL, Redis, ClickHouse, Grafana, Kafka Connect, or other
external systems are required. The project is intentionally
Kafka-focused.

ARCHITECTURE

                         EVENT PRODUCER
                              |
                              | key = user_id
                              v
                    +---------------------+
                    |     user-events     |
                    |     4 partitions    |
                    | replication factor 3|
                    +----------+----------+
                               |
                    Kafka consumer group
                               |
                +--------------+--------------+
                |                             |
          Processor A                    Processor B
                |                             |
                +--------------+--------------+
                               |
                    Quix Streams topology
                               |
             +-----------------+-----------------+
             |                 |                 |
             v                 v                 v
       PURCHASE BRANCH   USER ACTIVITY BRANCH  PRODUCT ACTIVITY
             |                 |                 |
       filter purchase         |                 |
             |                 |                 |
       group_by(product)  group_by(user)   group_by(product)
             |                 |                 |
       repartition         repartition       repartition
             |                 |                 |
       5-sec window        5-sec window      5-sec window
             |                 |                 |
           Count             Count             Count
             |                 |                 |
             v                 v                 v
    purchase-counts      user-activity      popular-products

MAIN TECHNOLOGIES

Kafka: Distributed event log and streaming backbone.

Quix Streams: Python stream-processing framework used for branching,
grouping, repartitioning, windows, stateful aggregation, and output
topics.

kafka-python: Used for the event producer and raw observer consumer.

BROKERS

Python clients use:

    localhost:9092
    localhost:9094
    localhost:9096

Kafka tools inside the Docker network were commonly run against:

    kafka-2:19092

The three bootstrap servers are initial contact points. Kafka then
provides metadata telling clients which broker is responsible for each
partition.

MAIN TOPICS

Input: user-events

Application outputs: purchase-counts user-activity popular-products

Quix internal topics: repartition__… changelog__…

The internal topics are implementation details of the stream-processing
topology, not normal application outputs.

USER-EVENTS

The input topic has:

    partitions = 4
    replication factor = 3

Example event:

    {
        "event_id": "EVT-000123",
        "user_id": "USER-42",
        "event_type": "purchase",
        "product_id": "PROD-103",
        "timestamp": 1786338984
    }

The producer uses:

    key = user_id

Therefore the original user-events stream is partitioned according to
user_id.

The producer continuously generates: product_view add_to_cart purchase
search

and prints the event ID, user, event type, product, partition, and
offset.

RAW CONSUMER

The raw consumer belongs to:

    raw-stream-consumers

It reads user-events directly and prints the records with partition and
offset information.

It is now only an observation/debug consumer.

The earlier manual Python windowing code was removed after the Quix
Streams implementation was established.

The raw consumer uses a different consumer group from the Quix
application:

    raw-stream-consumers
    purchase-window-processor

Therefore both groups independently receive the source stream.

If they shared the same group, Kafka would distribute partitions between
them instead of making both consumers receive all partitions.

QUIX STREAM PROCESSOR

The Quix application uses:

    consumer_group="purchase-window-processor"
    auto_offset_reset="earliest"

The input is:

    user-events

The input is represented as a streaming DataFrame/SDF.

The original SDF is kept intact so that multiple branches can be
created:

    purchase_sdf
    activity_sdf
    popular_sdf

This is important because each branch has independent transformations.

EVENT TIME

The producer puts an event timestamp inside the JSON record.

The processor uses:

    def extract_event_time(value, headers, timestamp, timestamp_type):
        return value["timestamp"] * 1000

The producer timestamp is in seconds.

Quix expects milliseconds.

Therefore:

    seconds * 1000 = milliseconds

This makes the event’s own timestamp the timestamp used for event-time
windowing instead of relying only on Kafka/processing-time timestamps.

PROCESSING TIME VS EVENT TIME

Processing time: When the processor receives the record.

Event time: When the event says the event happened.

Example:

    event timestamp = 10:00:03
    processor receives = 10:00:20

The event is old according to event time even though it was just
processed.

This distinction became important during the late-event experiments.

BRANCH 1 — PURCHASE COUNTS

Goal: Count purchases for each product in each 5-second event-time
window.

First:

    purchase_sdf = sdf.filter(
        lambda event: event["event_type"] == "purchase"
    )

Only purchase events remain.

Then:

    purchase_sdf = purchase_sdf.group_by(
        "product_id",
        name="purchase_count_by_product"
    )

Then:

    5-second tumbling window
    Count()
    final()

Output:

    purchase-counts

Example conceptual output:

    key = PROD-103

    {"count": 5, "start": ..., "end": ...}

BRANCH 2 — USER ACTIVITY

Goal: Count all events generated by each user in each 5-second window.

There is no event-type filter.

Therefore: product_view add_to_cart purchase search

all count.

Grouping:

    activity_sdf = sdf.group_by(
        "user_id",
        name="user_activity_by_user"
    )

Then:

    5-second tumbling window
    Count()
    final()

Output:

    user-activity

BRANCH 3 — PRODUCT ACTIVITY

Goal: Count all interactions received by each product in each 5-second
window.

There is no filter.

Therefore all event types contribute.

Grouping:

    popular_sdf = sdf.group_by(
        "product_id",
        name="product_activity_by_product"
    )

Then:

    5-second tumbling window
    Count()
    final()

Output:

    popular-products

Important: “popular-products” is an application topic name. The current
calculation is product activity/interactions, not a sophisticated
ranking algorithm.

GROUP_BY AND REPARTITIONING

Kafka originally partitions user-events by user_id because the producer
key is user_id.

But a product-based aggregation needs product_id.

Therefore group_by(“product_id”) can require a repartition.

Conceptually:

    user-events
        key = user_id
             |
             v
       original partitions
             |
             | group_by(product_id)
             v
       internal repartition topic
             |
             | key = product_id
             v
       product-based stateful processing

Likewise:

    group_by("user_id")
        -> user-based repartitioning if needed

The important principle is:

    The producer key determines original partitioning.
    group_by() determines the key needed by downstream processing.
    Repartitioning makes the physical Kafka layout match that processing key.

TUMBLING WINDOWS

The project uses:

    duration = 5 seconds

A tumbling window is fixed and non-overlapping:

    10:00:00 -> 10:00:05
    10:00:05 -> 10:00:10
    10:00:10 -> 10:00:15

Each event belongs to one window.

The windows are aligned to event-time boundaries. They are not simply
“five seconds after the first event received.”

LATE EVENTS AND GRACE PERIOD

A late event is an event whose event timestamp belongs to a window that
the processor has already considered closed.

The processor uses:

    grace_ms=30000

for the final project topology.

The grace period allows an event to arrive late and still be accepted
for the already-closed window.

An earlier experiment used:

    grace_ms=5000

A test produced:

    late_by_ms=169000

while grace was only 5000 ms, so the event was correctly skipped.

That was caused by the test setup: the processor was started after the
artificially old events had already been produced.

A correct experiment was then performed by: 1. Starting the processor
first. 2. Producing events for a window. 3. Advancing event time beyond
the window. 4. Sending an older event belonging to that window. 5.
Keeping it within the grace period.

The late event was accepted.

FINAL WINDOW RESULTS

The windowed aggregations use:

    .final()

This emits the final result of the window according to its event-time
and grace-period semantics.

STATEFUL PROCESSING

A windowed count is stateful.

The processor must remember information such as:

    product
    window
    current count

Quix Streams created changelog topics for these stateful operations.

Changelog topics are used to durably represent state and support
recovery.

Observed topic patterns:

    changelog__purchase-window-processor--...

Some changelog topics used:

    cleanup.policy=compact

They are internal state-management topics, not application outputs.

REPARTITION TOPICS

Observed examples included:

    repartition__purchase-window-processor--user-events--purchase_count_by_product
    repartition__purchase-window-processor--user-events--user_activity_by_user
    repartition__purchase-window-processor--user-events--product_activity_by_product

The final topology created these with:

    4 partitions
    replication factor 3

A repartition topic exists because downstream processing needs records
partitioned according to a different logical key.

OUTPUT TOPICS

The application-facing output topics are:

    purchase-counts
    user-activity
    popular-products

These contain derived stream results.

A downstream consumer could consume these topics and write to a
database, but this project intentionally does not add a database.

CONSUMER GROUPS

The Quix processor uses:

    purchase-window-processor

The raw consumer uses:

    raw-stream-consumers

Within a consumer group, Kafka distributes partitions among consumers.

Across different groups, each group independently consumes the topic.

SCALING

The project ran multiple copies of:

    python app/stream_processor/main.py

with the same:

    consumer_group="purchase-window-processor"

With four input partitions and two processor instances, Kafka
distributed the partitions between the two instances.

A possible assignment:

    Processor A -> P0, P1
    Processor B -> P2, P3

The exact assignment is controlled by Kafka.

Important rule:

    Partitions are the unit of parallelism.

Therefore: 4 partitions + 2 consumers -> up to 2 active consumers 4
partitions + 4 consumers -> up to 4 active consumers 4 partitions + 6
consumers -> 2 consumers are idle

REBALANCING

A rebalance occurs when consumer-group membership changes.

The project demonstrated:

    Before:
        Processor A -> P0, P1
        Processor B -> P2, P3

    Processor A stopped

    After rebalance:
        Processor B -> P0, P1, P2, P3

This showed Kafka automatically redistributing partition ownership after
a consumer failure.

FAILURE RECOVERY

The failure experiment demonstrated:

    consumer failure
        |
        v
    group membership changes
        |
        v
    rebalance
        |
        v
    partitions reassigned
        |
        v
    surviving processor continues

This is a major reason consumer groups provide fault tolerance.

CONSUMER LAG

Kafka exposes:

    CURRENT-OFFSET
    LOG-END-OFFSET
    LAG

Conceptually:

    LOG-END-OFFSET
           |
           | producer has written up to here
           v
    -------------------------
                  ^
                  |
            CURRENT-OFFSET
           consumer progress

Lag is the difference between the latest produced position and consumer
progress.

During normal project operation:

    LAG = 0

meaning the processors were keeping up with the producer.

BACKPRESSURE

The basic backpressure problem is:

    producer rate > consumer processing rate

Example:

    producer = 10,000 events/sec
    consumer = 5,000 events/sec

Then Kafka accumulates unprocessed records and consumer lag grows.

Kafka therefore acts as a durable buffer between producers and
consumers.

The project covered this concept through Kafka offsets and lag rather
than adding external monitoring software.

AT-LEAST-ONCE

The Quix application ran with:

    processing_guarantee="at-least-once"

At-least-once means processing is designed not to silently lose records,
but failure/recovery can cause an event to be processed more than once.

Conceptually:

    consume event
        |
        v
    process event
        |
        v
    processor crashes before progress is safely committed
        |
        v
    restart
        |
        v
    event may be processed again

Therefore:

    at-least-once != exactly-once end-to-end

IDEMPOTENCY

This connects directly to Project 1.

If an event is processed twice, an external side effect must be safe.

For example, a database operation could use:

    event_id
    order_id

as a unique/idempotency key.

This project did not add PostgreSQL. It establishes the Kafka processing
semantics needed to understand the problem.

IMPORTANT OFFSET LESSON

auto_offset_reset=“earliest” does NOT mean:

    "always replay the topic from the beginning."

It means:

    "if there is no valid committed offset, use the earliest available
     offset."

If the consumer group already has committed offsets, Kafka resumes from
those offsets.

To replay old data, use a new group or reset the existing group’s
offsets.

IMPORTANT EXPERIMENTAL LESSONS

Several failed attempts were useful learning experiences:

1.  Consumer appeared not to consume old records: The group had already
    committed offsets. earliest does not override them.

2.  Manual first window looked unusual: The manual implementation used
    processing time and started the window when the first event was
    received. Quix event-time windows are aligned to event-time
    boundaries.

3.  Artificial old timestamps were skipped: The events were far outside
    the grace period.

4.  Console consumer showed no output: A console consumer is independent
    of the Quix consumer. A result topic must actually contain records.

5.  Multiple group_by operations initially caused GroupByDuplicate:
    Explicit unique group_by names were used: purchase_count_by_product
    user_activity_by_user product_activity_by_product

6.  Output topics initially created by Quix used default topic settings:
    The important internal repartition/state topics were created with
    the desired 4 partitions and replication factor 3. Output-topic
    configuration should be explicitly managed when production-level
    partitioning and replication requirements matter.

WHY THE RAW CONSUMER WAS SIMPLIFIED

The raw consumer originally contained manual 5-second counting.

That was useful for understanding the problem, but it was replaced by
Quix Streams because Quix provides:

    event-time windows
    grace periods
    stateful aggregation
    repartitioning
    changelog/state management
    Kafka-backed stream-processing behavior

The raw consumer is now only an observer of the source stream.

FINAL TOPOLOGY

    Producer
       |
       | key=user_id
       v
    user-events
    4 partitions
       |
       +--------------------------------+
       |                                |
       |                                |
       v                                v
    raw-stream-consumers          purchase-window-processor
                                      |
                              +-------+-------+
                              |       |       |
                              v       v       v
                          purchase user    product
                          branch  activity activity
                              |       |       |
                              v       v       v
                          group_by group_by group_by
                          product   user   product
                              |       |       |
                              v       v       v
                         repartition topics
                              |
                              v
                         5-sec windows
                              |
                              v
                            Count
                              |
                    +---------+---------+
                    |         |         |
                    v         v         v
             purchase-   user-       popular-
             counts      activity    products

QUIX INTERNAL STATE

Stateful branches additionally create:

    repartition__...
    changelog__...

These are real Kafka topics and show how high-level stream-processing
operations map onto Kafka infrastructure.

IMPORTANT CONCEPTS LEARNED

1.  Topics are distributed logs.
2.  Partitions are the unit of Kafka parallelism.
3.  Replication provides fault tolerance for topic data.
4.  Keys influence partitioning.
5.  Consumer groups distribute partitions among consumers.
6.  Different consumer groups independently consume the same topic.
7.  group_by() can require repartitioning.
8.  Repartitioning aligns physical Kafka partitioning with downstream
    processing keys.
9.  Stateful operations need durable state.
10. Changelog topics support state recovery.
11. Tumbling windows are fixed, non-overlapping time intervals.
12. Event time is different from processing time.
13. Late events can be accepted within a grace period.
14. auto_offset_reset controls behavior when committed offsets are
    unavailable.
15. Consumer lag shows how far processing is behind the log.
16. Kafka buffers data when producers outpace consumers.
17. Rebalancing redistributes partitions after consumer membership
    changes.
18. At-least-once processing can cause duplicate processing.
19. Idempotency is required for safe external side effects under
    duplicate processing.
20. One source stream can branch into multiple independent processing
    topologies.
21. Kafka can be both the input and output backbone of a stream
    processor.
22. Stream processing is more than simply consuming messages: it is
    continuous transformation of an event log.

COMMANDS USED

Describe a topic:

    /opt/kafka/bin/kafka-topics.sh       --bootstrap-server kafka-2:19092       --describe       --topic user-events

List topics:

    /opt/kafka/bin/kafka-topics.sh       --bootstrap-server kafka-2:19092       --list

Inspect a consumer group:

    /opt/kafka/bin/kafka-consumer-groups.sh       --bootstrap-server kafka-2:19092       --describe       --group purchase-window-processor

Inspect offsets:

    /opt/kafka/bin/kafka-get-offsets.sh       --bootstrap-server kafka-2:19092       --topic user-events

Consume an output topic:

    /opt/kafka/bin/kafka-console-consumer.sh       --bootstrap-server kafka-2:19092       --topic purchase-counts       --from-beginning       --property print.key=true       --property print.partition=true       --property print.offset=true       --property key.separator=" | "

PROJECT COMPLETION

Implemented: [x] Continuous event producer [x] 4-partition replicated
input topic [x] Raw Kafka consumer [x] Quix Streams application [x]
Multiple stream branches [x] Filtering [x] group_by() [x] Repartitioning
[x] Stateful aggregation [x] 5-second tumbling windows [x] Event-time
processing [x] Late events [x] Grace periods [x] Final window results
[x] Changelog/state topics [x] Multiple output topics [x] Multiple
processor instances [x] Consumer-group scaling [x] Consumer-group
rebalancing [x] Failure/recovery behavior [x] Consumer lag [x]
Backpressure concept [x] At-least-once semantics

Intentionally excluded: PostgreSQL Redis ClickHouse Grafana Kafka
Connect Kubernetes external analytics systems

PROJECT STATUS

COMPLETE.

The purpose of Project 2 was to understand Kafka as an event-streaming
platform, not to build a production analytics stack.

The next Kafka project should introduce a fundamentally different
problem rather than continuing to add features to this topology.
