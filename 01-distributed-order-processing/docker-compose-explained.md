# Kafka KRaft Cluster — Complete Explainer

A 3-node Apache Kafka cluster running in **KRaft mode** (Kafka's built-in consensus system — no ZooKeeper). Every node plays two roles at once:

- **Broker** — stores actual topic data, serves producer/consumer requests.
- **Controller** — participates in a Raft-based election to manage cluster metadata (which brokers exist, who leads which partition, etc.).

```yaml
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

      KAFKA_LISTENERS: INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka-1:19092,EXTERNAL://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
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
      KAFKA_LISTENERS: INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka-2:19092,EXTERNAL://localhost:9094
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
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
      KAFKA_LISTENERS: INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka-3:19092,EXTERNAL://localhost:9096
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
```

---

## 1. Docker-Level Settings

These apply per-service and are standard Docker Compose, not Kafka-specific.

| Line | Meaning |
|---|---|
| `image: apache/kafka:4.0.0` | Which pre-built image to pull and run — the official Apache Kafka image, version 4.0.0. |
| `container_name: kafka-1` | Fixed, human-readable container name (instead of Docker's auto-generated one). Used for `docker logs kafka-1`, `docker exec -it kafka-1 ...`, etc. |
| `hostname: kafka-1` | The name this container is known by *inside the Docker network*. Other containers reach it by typing `kafka-1` rather than an IP. This exact name is reused throughout the Kafka config (quorum voters, advertised listeners). |
| `ports: "9092:9092"` | Format `"HOST:CONTAINER"`. Exposes container port 9092 as port 9092 *on your machine*. `kafka-2` and `kafka-3` map to host ports `9094` and `9096` instead, since all three containers share one machine and can't each claim host port 9092. |

---

## 2. Node Identity & Cluster Membership

```yaml
KAFKA_NODE_ID: 1
KAFKA_PROCESS_ROLES: broker,controller
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093
```

- **`KAFKA_NODE_ID`** — a unique integer per node (1, 2, 3). Used throughout the cluster to identify this specific node — including in the voter list below.
- **`KAFKA_PROCESS_ROLES: broker,controller`** — this process performs both jobs. In larger production clusters, controller and broker roles are often split onto separate dedicated nodes; here, for a small cluster, every node does both.
- **`KAFKA_CONTROLLER_QUORUM_VOTERS`** — the full list of controller nodes, as `nodeID@hostname:port`. **Identical on all three nodes.** This is how the controllers find each other and run Raft leader elections. With 3 voters, the quorum tolerates exactly 1 controller failure and still functions (a majority — 2 of 3 — must remain alive to elect a leader and commit metadata).

---

## 3. Listener Architecture

Kafka needs to tell clients an address to connect to — but the correct address depends on *where the client is connecting from*. A client on your laptop needs `localhost:<port>`; a client or process running inside the Docker network needs the container's Docker hostname (`kafka-1`, etc.), since `localhost` inside a container refers to that container itself, not your host machine or its siblings.

This config defines three separate listeners to serve three separate audiences:

```yaml
KAFKA_LISTENERS: INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka-1:19092,EXTERNAL://localhost:9092
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
```

- **`KAFKA_LISTENERS`** — which ports this broker binds to *inside the container*, and what each is for:
  - `INTERNAL://:19092` — for broker-to-broker traffic (data replication) and for anything else running inside the Docker network.
  - `EXTERNAL://:9092` — for clients connecting from outside Docker (your laptop).
  - `CONTROLLER://:9093` — Raft/controller election and metadata traffic, isolated from client and replication traffic entirely.

- **`KAFKA_ADVERTISED_LISTENERS`** — the address each listener hands out to clients when they ask "how do I reach you / the rest of the cluster?" This is the important part:
  - `INTERNAL` advertises `kafka-1:19092` — the container's Docker hostname. Only resolvable from *inside* the Docker network, but resolves correctly there via Docker's built-in DNS.
  - `EXTERNAL` advertises `localhost:9092` (or `9094`/`9096` on the other two nodes) — matching the host-port mapping, for your laptop.

- **`KAFKA_LISTENER_SECURITY_PROTOCOL_MAP`** — maps each custom listener name to an actual security protocol. Kafka ships with a few standard protocols (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`). Since `INTERNAL` and `EXTERNAL` are custom names Kafka doesn't recognize on its own, this map tells it: "both of these should behave as plain, unencrypted `PLAINTEXT` connections." The `CONTROLLER` listener is mapped the same way.

- **`KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL`** — brokers continuously replicate partition data to each other (a partition leader pushes writes to its followers). This setting tells Kafka explicitly: "use the `INTERNAL` listener for that broker-to-broker traffic." With multiple listeners defined, Kafka needs to be told which one inter-broker communication should use.

- **`KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER`** — tells Kafka which of the defined listeners is dedicated to controller/Raft traffic — links back to `CONTROLLER://:9093` above.

**Why the split matters:** without an `INTERNAL` listener, the only advertised address would be the `localhost`-based one meant for your laptop. That works fine from outside Docker, but breaks for anything happening *inside* the Docker network — broker-to-broker replication, or an admin CLI tool run via `docker exec` — because those processes would try to reach `localhost` and find only themselves, not the other containers. Splitting into `INTERNAL` (container hostnames, for internal use) and `EXTERNAL` (`localhost` + mapped port, for external use) gives each audience an address that actually works for them.

---

## 4. Replication & In-Sync Replicas (ISR)

### What replication means

A Kafka topic is split into **partitions** — each partition is an ordered, append-only log. With **replication factor 3**, each partition is stored as 3 identical copies across 3 different brokers:

```
Partition P0 (replication factor 3):
  Broker 1: [leader]    ← all reads/writes go through this copy
  Broker 2: [follower]  ← continuously copies from the leader
  Broker 3: [follower]  ← continuously copies from the leader
```

If the leader's broker dies, one of the followers is automatically promoted to leader — no data is lost, and clients are redirected to the new leader.

### What ISR means

**ISR (In-Sync Replicas)** is the subset of a partition's replicas that are currently fully caught up with the leader. A replica that falls behind (crashed, slow, network issue) is temporarily removed from the ISR list — it still holds a copy, just a stale, untrusted one — until it catches back up.

### The two internal topics

Kafka tracks its own bookkeeping as ordinary Kafka topics internally:

- **`__consumer_offsets`** — records how far each consumer group has read, so consumers know where to resume after a restart.
- **Transaction state log** — tracks the status (in-progress / committed / aborted) of transactional writes, used by Kafka's exactly-once producer feature.

```yaml
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
```

Both settings replicate these internal topics across all 3 brokers, so a single broker failure doesn't lose consumer progress or transaction state.

### The acknowledgment rule

```yaml
KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
```

**Replication factor** = how many copies should exist, eventually. **Min ISR** = how many of those copies must currently be *in-sync* before Kafka will acknowledge a write as successful.

| Brokers in sync | Result |
|---|---|
| 3 of 3 | ✅ Write succeeds |
| 2 of 3 (1 broker down) | ✅ Write still succeeds |
| 1 of 3 (2 brokers down) | ❌ Write rejected — too risky to acknowledge on a single copy |

This is a deliberate durability trade-off: with only 1 in-sync copy, acknowledging a write and then losing that single broker would silently destroy data. `min.insync.replicas` makes Kafka fail loudly instead, so the producer can retry rather than be lied to.

---

## 5. Inspecting the Live Quorum

```bash
/opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka-1:19092 \
  describe --status
```

- **`kafka-metadata-quorum.sh`** — an admin CLI specifically for inspecting the state of the KRaft controller quorum (the Raft election happening among the controller nodes).
- **`--bootstrap-server kafka-1:19092`** — the address to connect to first, in order to discover the rest of the cluster. Using the `INTERNAL` listener's port (`19092`) here — rather than `EXTERNAL`'s `9092` — matters when running this command *inside* a container (e.g., via `docker exec`), since only `INTERNAL`'s advertised addresses (container hostnames like `kafka-2`, `kafka-3`) are reachable from inside the Docker network.
- **`describe --status`** — the subcommand: return a snapshot of the current quorum state.

### Reading the output

```
ClusterId:              5L6g3nShT-eMCtK--X86sw
LeaderId:               2
LeaderEpoch:            1
HighWatermark:          160
MaxFollowerLag:         0
MaxFollowerLagTimeMs:   337
CurrentVoters:          [{"id": 1, ...}, {"id": 2, ...}, {"id": 3, ...}]
CurrentObservers:       []
```

- **`ClusterId`** — a unique ID generated once when the cluster first formed. All nodes agree on this single value — it's how they confirm they belong to the same cluster.
- **`LeaderId`** — the `KAFKA_NODE_ID` of the controller currently elected as Raft leader (here, node `2` = `kafka-2`). This leader is responsible for committing new cluster metadata (topic creation, partition leadership changes, etc.).
- **`LeaderEpoch`** — a counter that increments every time a *new* leader is elected (due to failure, restart, etc.). Epoch `1` means this is the first leader since the cluster started; if the leader changed again, this would become `2`, letting nodes detect and discard messages from a leader that's no longer valid.
- **`HighWatermark`** — the offset up to which the Raft **metadata** log has been safely replicated to a majority of controllers (i.e., committed, durable). This counts internal metadata records (like "topic X was created"), not your actual message data — and it climbs continuously as normal cluster housekeeping happens.
- **`MaxFollowerLag`** — the largest lag, in log records, of any follower controller behind the leader. `0` means every follower is fully caught up.
- **`MaxFollowerLagTimeMs`** — same idea, measured in time: how long since any follower last confirmed being fully synced. A small number reflects normal heartbeat intervals.
- **`CurrentVoters`** — the full list of controllers with voting rights in the Raft quorum, along with their `CONTROLLER` listener endpoints — this reflects `KAFKA_CONTROLLER_QUORUM_VOTERS` back at you.
- **`CurrentObservers`** — non-voting quorum members (nodes that receive metadata updates but don't vote in elections). Empty here — all 3 nodes are full voters.

### Why every broker reports the same `LeaderId`

This is not "each broker has its own leader" — there is **one** controller leader for the entire cluster at any given moment, and asking three different brokers just queries three different vantage points on that single shared fact.

Mechanically: all 3 controllers continuously communicate over the `CONTROLLER` listener (port `9093`) using Raft consensus. Raft elects exactly one leader at a time, and that fact — "node X is the leader" — is itself replicated to every voter as part of the Raft metadata log. So each node's `describe --status` is reading its own locally-synced copy of that one fact — and because Raft guarantees consistency across all voters, every node reports the identical, correct answer.

If the current leader crashes, the remaining controllers hold a new election, `LeaderEpoch` increments, and a fresh `describe --status` run on every node will again show unanimous agreement — just on the new leader. This consistency guarantee — every node in agreement, no matter which one you ask — is the entire purpose of Raft/KRaft. It's what prevents "split-brain" scenarios where different nodes disagree about who's in charge and start accepting conflicting writes.