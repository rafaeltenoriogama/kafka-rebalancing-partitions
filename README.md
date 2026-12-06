# Kafka Cluster Partition Rebalancing

<p align="center">
  <img src="./source/readme-cover.png" alt="Cover Image" style="width:85%; height:auto;"/>
</p>

A practical repository for exploring and experimenting with Apache Kafka partition rebalancing strategies in dynamic cluster environments.

## Overview

This project demonstrates how to:

1. Set up a multi-broker Kafka cluster with ZooKeeper
2. Create topics and produce messages to the cluster
3. Add new brokers to a running cluster
4. Generate and execute partition reassignment plans
5. Monitor the rebalancing process using management UIs

## Architecture

The repository contains two Docker Compose configurations:

### Primary Cluster (`docker-compose.yml`)

- **ZooKeeper**: Cluster coordination (port 2181)
- **Kafka Brokers**: 3 brokers (kafka-1, kafka-2, kafka-3)
  - External ports: 9093, 9095, 9097
  - Internal communication: 9092
- **Management UIs**:
  - **AKHQ** (port 8082): Open-source Kafka management interface
  - **Redpanda Console** (port 8081): Commercial solution with free tier features for comparison
- **Kafka REST Proxy** (port 8083): REST API for Kafka operations

### Scale-Up Configuration

A second Docker Compose file adds an additional Kafka broker to be started after the cluster is running and has data, simulating a real-world cluster expansion scenario.

## Cluster Configuration

The cluster is configured with production-ready replication settings:

- Replication factor: 3
- Min in-sync replicas: 2
- Transaction log replication: 3
- Transaction log min ISR: 2

## Python Scripts

The repository includes Python scripts for managing the rebalancing process:

1. **Topic Creation**: Create topics with specific partition and replication configurations
2. **Message Production**: Generate and publish test messages to topics
3. **Reassignment Planning**: Analyze current partition distribution and generate optimal reassignment plans
4. **Reassignment Execution**: Apply the generated reassignment plan to move partitions across brokers

## Getting Started

### Prerequisites

- Docker and Docker Compose
- Python 3.x
- Kafka Python client libraries

### Setup

1. **Start the initial cluster**:

   ```bash
   docker-compose up -d
   ```

2. **Verify cluster health**:
   - AKHQ: <http://localhost:8082>
   - Redpanda Console: <http://localhost:8081>

3. **Create topics and produce messages**:

   ```bash
   python create-topics-with-python.py
   python produce-messages.py
   ```

4. **Add new broker**:

   ```bash
   docker-compose -f docker-compose.broker.yml up -d
   ```

   Note: The new broker will start with 0 partitions assigned.

5. **Generate reassignment plan**:

   ```bash
   python planning-reassignment.py
   ```

6. **Execute partition reassignment**:

   ```bash
   python execute-reassignment.py
   ```

7. **Monitor the rebalancing**:
   Watch the partition distribution change in real-time using AKHQ or Redpanda Console.

## Management UI Comparison

### 🟢 AKHQ

<p align="center">
  <img src="./source/akhq-logo.jpg" alt="AKHQ Logo" style="width:80%; height:auto;"/>
</p>

**AKHQ** is a fully open-source Kafka management interface.  
It provides a powerful and intuitive UI for managing topics, consumer groups, and monitoring cluster activity.  
Additionally, AKHQ supports **user and group authentication**, making it suitable even for more advanced or multi-user setups.

### 🟠 Redpanda Kafka UI

<p align="center">
  <img src="./source/redpanda-logo.jpg" alt="Redpanda Logo" style="width:50%; height:auto;"/>
</p>

**Redpanda Console** offers a sleek, modern UI and includes several **free features**, such as topic browsing, consumer lag tracking, and performance metrics visualization.  
It also includes **premium features** for advanced monitoring and enterprise environments if needed.

## Learning Objectives

- Understand Kafka partition distribution and rebalancing
- Practice safe cluster scaling operations
- Learn to generate and validate reassignment plans
- Monitor cluster health during rebalancing
- Compare different Kafka management tools

## Resource Limits

Adjust these limits based on your system resources.

## Network

All services run on a dedicated bridge network (`kafka-net`) for isolated internal communication.

## Notes

- Always generate and review reassignment plans before execution
- Monitor replication progress during reassignment
- Ensure sufficient disk space and network bandwidth for partition movement
- The cluster uses PLAINTEXT security for simplicity; add security configurations for production use

## License

[MIT License]

Copyright (c) 2025 Rafael Tenorio Gama

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE

## Contributing

Contributions welcome! Please feel free to submit issues or pull requests.
