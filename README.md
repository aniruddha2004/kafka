# Kafka Projects

A collection of hands-on projects built while learning Apache Kafka — from fundamentals to real distributed systems patterns.

## Projects

| # | Project | Description |
|---|---------|-------------|
| 1 | [distributed-order-processing](./distributed-order-processing) | A distributed order processing pipeline: 3-broker Kafka cluster (KRaft mode) + PostgreSQL sink. A Python producer publishes keyed order events, and a consumer worker processes them and persists them to Postgres. Covers Fundamentals like partitions, consumer groups, ordering, replication, and acks. |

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
