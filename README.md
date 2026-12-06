# Kafka Cluster Partition Rebalancing

<p align="center">
  <img src="./source/readme-cover.png" alt="Kafka partition rebalancing project illustration" width="520">
</p>

Start with three Kafka brokers, publish sample events, and bring a fourth broker into the cluster. Then write and apply a replica reassignment plan, and verify that the existing data moved to the new broker. The lab uses Docker Compose, Python, and Kafka's command-line tools.

## What changes during reassignment

Kafka keeps existing replicas on their assigned brokers when a new broker joins. The planner in this lab replaces one source broker ID with the target broker ID wherever it finds that source in a user topic's replica list. Kafka copies the data to the new replica before dropping the old one. The partition ID and replication factor stay the same. [Apache Kafka operations guide](https://kafka.apache.org/38/operations/basic-kafka-operations/)

For example, with broker `1` as the source and broker `4` as the destination, a partition assigned to brokers `1, 2, 3` ends up on brokers `4, 2, 3`. This moves the source broker's replicas to broker 4 and lets you observe the migration.

```mermaid
flowchart LR
    subgraph Before["Before · topic-2 / partition 0"]
        B1["Broker 1"]
        B2["Broker 2"]
        B3["Broker 3"]
    end
    subgraph After["After · topic-2 / partition 0"]
        A4["Broker 4"]
        A2["Broker 2"]
        A3["Broker 3"]
    end
    B1 -->|"Replica moves"| A4
    B2 --> A2
    B3 --> A3
```

## What runs in Docker

| Service | Role | Local access |
| --- | --- | --- |
| Kafka brokers 1–3 | Confluent Kafka 7.5.0 brokers that host the initial replicas | `localhost:9093`, `localhost:9095`, `localhost:9097` |
| Kafka broker 4 | Joins the same cluster through the shared Docker network and receives reassigned replicas | `localhost:9105` |
| ZooKeeper | Coordinates broker registration and cluster metadata for this Kafka deployment | Docker network |
| Kafka REST Proxy | Exposes an HTTP API for Kafka operations such as listing topics | [localhost:8083/topics](http://localhost:8083/topics) |
| AKHQ | Lets you inspect topics, partitions, replicas, and in-sync replicas | [localhost:8082](http://localhost:8082) |
| Redpanda Console | Lets you view brokers, partition details, and sample records | [localhost:8081](http://localhost:8081) |

The host-side Python producer and admin client use the published Kafka listeners. The planner and executor call Kafka CLI tools inside `kafka-1`. [Base Compose stack](./docker-compose.yml) · [Fourth broker](./docker-compose.broker.yml)

## Run the local lab

Run the commands from the repository root with Docker Compose and Python 3 installed.

### 1. Start the three-broker cluster

```sh
docker compose -p kafka-cluster-rebalancing-partitions up -d
python3 -m venv .venv
.venv/bin/python -m pip install kafka-python
docker exec kafka-1 kafka-broker-api-versions --bootstrap-server kafka-1:9092
```

The explicit project name creates the external network required by broker 4. Wait until the broker command reports IDs `1`, `2`, and `3` before creating topics.

### 2. Create topics and publish sample records

```sh
.venv/bin/python scripts/development-with-icons/create-topics-with-python.py
.venv/bin/python scripts/development-with-icons/produce-messages.py
```

The topic script creates `topic-1` through `topic-4` with three partitions each and a replication factor of three. The producer continuously sends JSON records to user topics. Stop it with `Ctrl+C` or leave it running in its own terminal while the replicas move.

The topic script has a hardcoded banner that says 12 topics and may print `Exception not defined` after submitting the create request. Confirm that the final list contains all four sample topics before proceeding.

### 3. Add broker 4 and review a plan

```sh
docker compose -f docker-compose.broker.yml up -d
docker exec kafka-1 kafka-broker-api-versions --bootstrap-server kafka-1:9092
.venv/bin/python scripts/development-with-icons/planning-reassignment.py
```

Wait for broker ID `4` to appear before running the planner. On a fresh cluster, enter `1` at **Broker origem** and `4` at **Broker destino**. Review `reassignment-plan.json` in the repository root. Each entry specifies the topic, partition, and target replica list. The planner skips internal topics and applies the same source-to-target replacement across the user topics it finds.

### 4. Apply the plan and verify the result

```sh
.venv/bin/python scripts/development-with-icons/execute-reassignment.py
```

Type `s` to confirm. The executor copies the JSON into `kafka-1`, submits it to `kafka-reassign-partitions`, and polls the current replica lists for the planned assignments. You can also ask Kafka for the status directly.

```sh
docker exec kafka-1 kafka-reassign-partitions \
  --bootstrap-server kafka-1:9092 \
  --reassignment-json-file /tmp/reassignment-plan.json --verify
```

## Inspect the cluster in the browser

### AKHQ

<img src="./source/akhq-logo.jpg" alt="AKHQ logo" width="300">

Open a sample topic and check the replica broker IDs and the **ISR** list, which shows the replicas that are in sync. After the move from broker `1`, the new assignment should include broker `4` and the ISR list should eventually include all three assigned brokers. [Open AKHQ](http://localhost:8082)

### Redpanda Console

<img src="./source/redpanda-logo.jpg" alt="Redpanda illustration" width="300">

Open **Topics**, select `topic-1`, and inspect its partitions and JSON messages. Compare the placement before and after the reassignment and check that the sample records are still available. [Open Redpanda Console](http://localhost:8081)

## Stop the lab

Stop the producer if it is still running, then stop broker 4 before removing the network that it shares with the base stack.

```sh
docker compose -f docker-compose.broker.yml down
docker compose -p kafka-cluster-rebalancing-partitions down
```

## Script variants

| Directory | Purpose |
| --- | --- |
| [development-with-icons](./scripts/development-with-icons/) | Local lab workflow, including topic creation, message production, planning, and execution |
| [production-no-icons](./scripts/production-no-icons/) | Docker-based planning and execution examples with plain-text logs |
| [sasl-ssl-cluster](./scripts/sasl-ssl-cluster/) | Planning and execution examples for Kafka clusters using SASL/SSL with SCRAM-SHA-512 |
| [with-truststore](./scripts/sasl-ssl-cluster/with-truststore/) | SASL/SSL executor variants for test runs and rollback using a Java truststore |

The bundled Docker lab uses PLAINTEXT listeners. The SASL/SSL examples use placeholder connection settings, and some disable certificate or hostname verification. Review TLS verification and supply your own connection settings locally before using them with a real cluster.

## License

[MIT](./LICENSE)
