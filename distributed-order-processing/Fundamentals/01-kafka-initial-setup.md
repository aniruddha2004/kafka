# Distributed Order Processing --- Kafka Lab

## Part 1: Initial Kafka Cluster Setup

This document records the initial setup of the hands-on Kafka project
exactly as we built it.

The purpose of this project is to learn Kafka by operating a real
multi-broker cluster and deliberately experimenting with topics,
partitions, replication, consumer groups, offsets, failures, leader
election, hot partitions, and scaling.

We are using:

-   Docker Compose
-   Apache Kafka 4.0.0
-   KRaft mode
-   3 Kafka brokers
-   3 KRaft controller voters
-   No ZooKeeper

------------------------------------------------------------------------

## 1. Project Goal

The eventual system will look like:

``` text
                    ┌──────────────┐
                    │ Order API    │
                    │   Producer   │
                    └──────┬───────┘
                           │
                           ▼
                  ┌─────────────────┐
                  │      Kafka      │
                  │                 │
                  │ orders topic    │
                  │ P0 P1 P2 P3     │
                  └────────┬────────┘
                           │
              ┌────────────┼────────────┐
              ▼            ▼            ▼
           Worker 1     Worker 2     Worker 3
           Consumer     Consumer      Consumer
              │            │            │
              └────────────┼────────────┘
                           ▼
                     PostgreSQL
```

The complete project will eventually contain:

``` text
distributed-order-processing/
├── docker-compose.yml
├── kafka/
├── producer/
├── consumer/
├── api/
├── postgres/
└── README.md
```

We are deliberately building this incrementally instead of creating
everything at once.

------------------------------------------------------------------------

# 2. Step 1 --- Create the Project

Create the project directory:

``` bash
mkdir distributed-order-processing
cd distributed-order-processing
```

The working directory used for this lab was:

``` text
~/projects/personal/kafka-projects/distributed-order-processing
```

Open the directory in your editor if desired:

``` bash
code .
```

At this stage, do not create producer or consumer code.

------------------------------------------------------------------------

# 3. Step 1 --- Create the Kafka Docker Compose File

Create:

``` text
docker-compose.yml
```

Initial cluster configuration:

``` yaml
services:

  kafka-1:
    image: apache/kafka:4.0.0
    container_name: kafka-1
    hostname: kafka-1
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller

      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093

      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER

      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2

  kafka-2:
    image: apache/kafka:4.0.0
    container_name: kafka-2
    hostname: kafka-2
    ports:
      - "9094:9092"
    environment:
      KAFKA_NODE_ID: 2
      KAFKA_PROCESS_ROLES: broker,controller

      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093

      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9094
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER

      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2

  kafka-3:
    image: apache/kafka:4.0.0
    container_name: kafka-3
    hostname: kafka-3
    ports:
      - "9096:9092"
    environment:
      KAFKA_NODE_ID: 3
      KAFKA_PROCESS_ROLES: broker,controller

      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093

      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9096
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER

      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
```

This first version exposed a networking problem that we discovered
during the lab. The corrected configuration is documented below.

------------------------------------------------------------------------

# 4. Start the Cluster

Start the services:

``` bash
docker compose up -d
```

The environment used an external Compose provider and printed:

``` text
Executing external compose provider "/home/aniruddha_ghosh/.local/bin/docker-compose".
```

This message is not a Kafka error. It only indicates which Compose
implementation Docker is using.

Verify:

``` bash
docker ps
```

The expected state is three running containers:

``` text
kafka-1
kafka-2
kafka-3
```

Observed initial output confirmed:

``` text
kafka-3   Up
kafka-1   Up
kafka-2   Up
```

------------------------------------------------------------------------

# 5. Understanding the Initial Kafka Nodes

Each Kafka node was configured with:

``` yaml
KAFKA_PROCESS_ROLES: broker,controller
```

Therefore every node performs two roles:

``` text
Kafka Node
   │
   ├── Broker
   │     └── Handles Kafka data and client requests
   │
   └── Controller
         └── Participates in cluster metadata management
```

Because this is KRaft mode, there is no ZooKeeper.

The three nodes are:

``` text
kafka-1 → node ID 1
kafka-2 → node ID 2
kafka-3 → node ID 3
```

------------------------------------------------------------------------

# 6. Inspect the KRaft Controller Quorum

The first inspection command was:

``` bash
docker exec -it kafka-1 \
  /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka-1:9092 \
  describe --status
```

The initial output contained:

``` text
ClusterId:              5L6g3nShT-eMCtK--X86sw
LeaderId:               3
LeaderEpoch:            1
HighWatermark:          422
MaxFollowerLag:         0
MaxFollowerLagTimeMs:   455
CurrentVoters:          [{"id": 1, "directoryId": null, "endpoints": ["CONTROLLER://kafka-1:9093"]}, {"id": 2, "directoryId": null, "endpoints": ["CONTROLLER://kafka-2:9093"]}, {"id": 3, "directoryId": null, "endpoints": ["CONTROLLER://kafka-3:9093"]}]
CurrentObservers:       []
```

The same cluster ID was observed through another broker.

Important fields:

### ClusterId

``` text
5L6g3nShT-eMCtK--X86sw
```

This identifies the Kafka cluster.

### LeaderId

The initial controller leader was:

``` text
3
```

This means Kafka controller node 3 was the current KRaft controller
leader.

This is **not the same thing as a partition leader**.

### CurrentVoters

The controller quorum contains:

``` text
1
2
3
```

All three nodes are KRaft controller voters.

### MaxFollowerLag

Initially:

``` text
0
```

The controller followers were caught up.

------------------------------------------------------------------------

# 7. Important Networking Problem We Discovered

The initial configuration advertised:

``` text
kafka-2 → localhost:9094
kafka-3 → localhost:9096
```

This is correct for clients running on the host, but incorrect for
clients running inside Docker.

Inside `kafka-1`, for example:

``` text
localhost
```

means:

``` text
kafka-1 itself
```

It does not mean the host or `kafka-2`.

This produced warnings such as:

``` text
Connection to node 3 (localhost/127.0.0.1:9096) could not be established.
Connection to node 2 (localhost/127.0.0.1:9094) could not be established.
```

The Kafka cluster itself was healthy, but the advertised addresses were
unsuitable for inter-container communication.

------------------------------------------------------------------------

# 8. Correct Kafka Listener Configuration

We corrected the configuration by separating:

-   Internal Docker communication
-   External host communication
-   Controller communication

For each broker we used:

``` yaml
KAFKA_LISTENERS: INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
```

And the advertised listeners were broker-specific.

### kafka-1

``` yaml
KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka-1:19092,EXTERNAL://localhost:9092
```

### kafka-2

``` yaml
KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka-2:19092,EXTERNAL://localhost:9094
```

### kafka-3

``` yaml
KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka-3:19092,EXTERNAL://localhost:9096
```

This gives us:

``` text
Inside Docker:

kafka-1:19092
kafka-2:19092
kafka-3:19092
```

and:

``` text
From host:

localhost:9092 → kafka-1
localhost:9094 → kafka-2
localhost:9096 → kafka-3
```

The important distinction is:

``` text
listeners
    ↓
Where Kafka listens/binds

advertised.listeners
    ↓
The addresses Kafka tells clients to use
```

------------------------------------------------------------------------

# 9. Kafka Controller Listener Requirement

During the listener correction, `kafka-2` temporarily failed with:

``` text
IllegalArgumentException:
requirement failed:
controller.listener.names must contain at least one value
appearing in the 'listeners' configuration when running the KRaft controller role
```

The cause was that the controller listener configuration did not
correctly match the listener list.

Because every node is:

``` text
broker,controller
```

the listener configuration must contain:

``` text
CONTROLLER
```

and:

``` yaml
KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
```

must refer to it.

The final listener configuration therefore contains:

``` text
INTERNAL
EXTERNAL
CONTROLLER
```

------------------------------------------------------------------------

# 10. Restart the Corrected Cluster

After fixing the listeners:

``` bash
docker compose down
docker compose up -d
```

Then:

``` bash
docker ps
```

All three brokers successfully started.

The cluster was then checked using the internal listener:

``` bash
docker exec -it kafka-1 bash
```

and:

``` bash
/opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka-1:19092 \
  describe --status
```

Observed:

``` text
ClusterId:              5L6g3nShT-eMCtK--X86sw
LeaderId:               2
LeaderEpoch:            1
HighWatermark:          160
MaxFollowerLag:         0
MaxFollowerLagTimeMs:   337
CurrentVoters:          [{"id": 1, "directoryId": null, "endpoints": ["CONTROLLER://kafka-1:9093"]}, {"id": 2, "directoryId": null, "endpoints": ["CONTROLLER://kafka-2:9093"]}, {"id": 3, "directoryId": null, "endpoints": ["CONTROLLER://kafka-3:9093"]}]
CurrentObservers:       []
```

At this point:

``` text
KRaft controller leader = node 2
```

The exact controller leader can change after restarts; it does not have
to be a particular node.

------------------------------------------------------------------------

# 11. Verify All Three Brokers

Using:

``` bash
/opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server kafka-2:19092 | grep " (id:"
```

we observed:

``` text
kafka-2:19092 (id: 2 rack: null isFenced: false) -> (
kafka-1:19092 (id: 1 rack: null isFenced: false) -> (
kafka-3:19092 (id: 3 rack: null isFenced: false) -> (
```

This established that Kafka knows about all three brokers:

``` text
Broker 1 → kafka-1
Broker 2 → kafka-2
Broker 3 → kafka-3
```

All were:

``` text
isFenced: false
```

meaning the brokers were active and not fenced.

------------------------------------------------------------------------

# 12. Current Cluster Architecture

At the end of the initial setup:

``` text
                         Kafka Cluster
                              │
             ┌────────────────┼────────────────┐
             │                │                │
             ▼                ▼                ▼
         kafka-1           kafka-2           kafka-3
         Node ID 1         Node ID 2         Node ID 3
         Broker            Broker            Broker
         Controller        Controller        Controller
             │                │                │
             └────────────────┼────────────────┘
                              │
                       KRaft quorum
                         voters 1,2,3
```

Internal broker communication uses:

``` text
kafka-1:19092
kafka-2:19092
kafka-3:19092
```

Controller communication uses:

``` text
kafka-1:9093
kafka-2:9093
kafka-3:9093
```

Host access uses:

``` text
localhost:9092 → kafka-1
localhost:9094 → kafka-2
localhost:9096 → kafka-3
```
