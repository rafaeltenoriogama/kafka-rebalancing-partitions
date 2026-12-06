# Kafka Cluster Partition Rebalancing

<p align="center">
  <img src="./source/readme-cover.png" alt="Kafka partition rebalancing project illustration" style="width:85%; height:auto;"/>
</p>

A hands-on Apache Kafka lab for adding a broker and reassigning partition replicas. It includes a Docker Compose cluster, Python scripts for planning and executing reassignments, and examples for SASL/SSL clusters.

## Run the local lab

You need Docker with the Compose plugin and Python 3. Run these commands from the repository root.

### 1. Start the three-broker cluster

```sh
docker compose -p kafka-cluster-rebalancing-partitions up -d
python3 -m venv .venv
.venv/bin/python -m pip install kafka-python
```

The Compose stack includes ZooKeeper, three Kafka brokers, AKHQ, Redpanda Console, and Kafka REST Proxy. The explicit Compose project name creates the network expected by the fourth broker's Compose file.

### 2. Create topics and produce sample messages

```sh
.venv/bin/python scripts/development-with-icons/create-topics-with-python.py
.venv/bin/python scripts/development-with-icons/produce-messages.py
```

The topic script creates four topics with three partitions each and a replication factor of three.

### 3. Add broker 4 and review a reassignment plan

```sh
docker compose -f docker-compose.broker.yml up -d
.venv/bin/python scripts/development-with-icons/planning-reassignment.py
```

Choose an existing broker with replicas as the source and broker `4` as the destination. The planner writes `reassignment-plan.json` in the current directory. Review the replica assignments before applying the plan.

### 4. Execute and monitor the reassignment

```sh
.venv/bin/python scripts/development-with-icons/execute-reassignment.py
```

The executor asks for confirmation before submitting the plan. Monitor partition assignments in AKHQ at `http://localhost:8082` or Redpanda Console at `http://localhost:8081`.

## Script variants

| Directory | Purpose |
| --- | --- |
| [development-with-icons](scripts/development-with-icons/) | Local lab workflow, including topic creation, message production, planning, and execution |
| [production-no-icons](scripts/production-no-icons/) | Docker-based planning and execution with plain-text logs |
| [sasl-ssl-cluster](scripts/sasl-ssl-cluster/) | Planning and execution examples for Kafka clusters using SASL/SSL with SCRAM-SHA-512 |
| [with-truststore](scripts/sasl-ssl-cluster/with-truststore/) | SASL/SSL executor variants for test runs and rollback using a Java truststore |

The bundled Docker lab uses PLAINTEXT listeners. The SASL/SSL scripts contain fictitious connection settings and some disable certificate or hostname verification. Review TLS verification and supply your own connection settings locally before using them with a real cluster.

## License

[MIT](LICENSE)
