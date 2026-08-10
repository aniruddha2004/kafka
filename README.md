# Kafka Projects

A collection of hands-on projects built while learning Apache Kafka — from fundamentals to real distributed systems patterns.

## Projects

| # | Project | Description |
|---|---------|-------------|
| 1 | [distributed-order-processing](./01-distributed-order-processing) | A distributed order processing pipeline: 3-broker Kafka cluster (KRaft mode) + PostgreSQL sink. A Python producer publishes keyed order events, and a consumer worker processes them and persists them to Postgres. Covers fundamentals like partitions, consumer groups, ordering, replication, and acks. |
| 2 | [order-streaming-platform](./02-order-streaming-platform) | Kafka as an event-streaming platform: a Quix Streams app consumes a continuous `user-events` stream, branches into 3 topologies, and computes 5-second event-time tumbling-window counts (purchases per product, user activity, product activity) with graceful handling of late events, repartitioning, changelog state, and consumer-group scaling/rebalancing. Kafka-only — no external databases. |

> More projects coming soon as the learning journey continues.

## Structure

Each project lives in its own directory and contains:

- Its own detailed `README.md` with full setup & run instructions
- Docker Compose files for infrastructure
- Application code (producers, consumers, etc.)

## Requirements

- Docker & Docker Compose
- Python 3.x (with a virtual environment — see each project's README)
- A Kafka client library such as `kafka-python` (see each project's README)
