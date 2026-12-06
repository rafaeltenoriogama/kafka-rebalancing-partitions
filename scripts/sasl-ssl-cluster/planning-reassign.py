#!/usr/bin/env python3
"""
Kafka Partition Reassignment Planner
Generates reassignment plan for moving partitions between brokers
Adapted for real Kafka clusters with SASL_SSL authentication
"""

from kafka.admin import KafkaAdminClient
import json
import sys
import ssl
from datetime import datetime

def log(message, level="INFO"):
    """Logs message with timestamp"""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] [{level}] {message}")
    sys.stdout.flush()

def create_admin_client(bootstrap_servers, username, password):
    """Creates and returns KafkaAdminClient with SASL_SSL authentication"""
    log("Creating Kafka Admin Client connection")
    
    # Create SSL context
    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE
    
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            security_protocol="SASL_SSL",
            sasl_mechanism="SCRAM-SHA-512",
            sasl_plain_username=username,
            sasl_plain_password=password,
            ssl_context=ssl_context,
        )
        log("Successfully connected to Kafka cluster")
        return admin_client
    except Exception as e:
        log(f"Failed to connect to Kafka cluster: {e}", "ERROR")
        sys.exit(1)

def get_topics(admin_client):
    """Retrieves all topics except internal ones"""
    log("Fetching topic list from cluster")
    
    try:
        all_topics = admin_client.list_topics()
        topics = [t for t in all_topics if not t.startswith('_')]
        log(f"Found {len(topics)} topics")
        return topics
    except Exception as e:
        log(f"Failed to list topics: {e}", "ERROR")
        sys.exit(1)

def get_partitions(admin_client, topic):
    """Retrieves partitions for a single topic"""
    try:
        topic_desc = admin_client.describe_topics([topic])[0]
        partitions = topic_desc['partitions']
        partitions.sort(key=lambda p: p['partition'])
        
        partition_data = []
        for partition in partitions:
            partition_num = partition['partition']
            replicas = partition['replicas']
            partition_data.append((partition_num, replicas))
        
        return partition_data
    except Exception as e:
        log(f"Failed to get partitions for topic {topic}: {e}", "WARN")
        return []

def get_partitions_batch(admin_client, topics):
    """Retrieves partitions for multiple topics in batch"""
    try:
        topics_descriptions = admin_client.describe_topics(topics)
        
        result = {}
        for topic_desc in topics_descriptions:
            topic = topic_desc['topic']
            partitions = topic_desc['partitions']
            partitions.sort(key=lambda p: p['partition'])
            
            partition_data = []
            for partition in partitions:
                partition_num = partition['partition']
                replicas = partition['replicas']
                partition_data.append((partition_num, replicas))
            
            result[topic] = partition_data
        
        return result
    except Exception as e:
        log(f"Failed to describe topics in batch: {e}", "WARN")
        return {}

def analyze_distribution(admin_client, topics):
    """Analyzes partition distribution across brokers"""
    log("Analyzing partition distribution")
    counts = {}
    total = len(topics)
    
    for i, topic in enumerate(topics, 1):
        if i % 10 == 0 or i == total:
            log(f"Processing topic {i}/{total}")
        
        for _, replicas in get_partitions(admin_client, topic):
            for broker in replicas:
                counts[broker] = counts.get(broker, 0) + 1
    
    log("Current replica distribution:")
    for broker in sorted(counts.keys()):
        log(f"  Broker {broker}: {counts[broker]} replicas")
    
    return counts

def create_plan(admin_client, topics, source_broker, target_broker):
    """Creates reassignment plan"""
    log(f"Creating reassignment plan: Broker {source_broker} -> Broker {target_broker}")
    
    plan = {"version": 1, "partitions": []}
    total = len(topics)
    moved_count = 0
    
    for i, topic in enumerate(topics, 1):
        if i % 10 == 0 or i == total:
            log(f"Planning topic {i}/{total}: {topic}")
        
        for partition, replicas in get_partitions(admin_client, topic):
            if source_broker in replicas:
                new_replicas = [target_broker if r == source_broker else r for r in replicas]
                plan["partitions"].append({
                    "topic": topic,
                    "partition": partition,
                    "replicas": new_replicas,
                    "log_dirs": ["any"] * len(new_replicas)
                })
                moved_count += 1
    
    log(f"Plan created: {moved_count} partitions will be moved")
    return plan, moved_count

def main():
    log("=== Kafka Partition Reassignment Planner ===")
    
    # Configuration (example values)
    # Example configuration for a SASL_SSL cluster.
    bootstrap_servers = "broker-1.example.com:9093,broker-2.example.com:9093"
    username = "example-user"
    password = "example-sasl-password"
    
    # Create admin client
    admin_client = None
    
    try:
        admin_client = create_admin_client(bootstrap_servers, username, password)
        
        # Get topics
        topics = get_topics(admin_client)
        
        if not topics:
            log("No topics found", "ERROR")
            sys.exit(1)
        
        # Analyze distribution
        distribution = analyze_distribution(admin_client, topics)
        
        if not distribution:
            log("No partition data found", "ERROR")
            sys.exit(1)
        
        # Get user input
        print("\nAvailable brokers:", sorted(distribution.keys()))
        
        try:
            source = int(input("Source broker ID: "))
            target = int(input("Target broker ID: "))
        except ValueError:
            log("Invalid broker ID", "ERROR")
            sys.exit(1)
        
        if source == target:
            log("Source and target brokers cannot be the same", "ERROR")
            sys.exit(1)
        
        # Validate source broker
        if source not in distribution:
            log(f"Source broker {source} not found in cluster", "ERROR")
            sys.exit(1)
        
        log(f"Planning reassignment: Broker {source} -> Broker {target}")
        
        # Create plan
        plan, moved_count = create_plan(admin_client, topics, source, target)
        
        if moved_count == 0:
            log(f"No partitions found on broker {source}", "WARN")
            sys.exit(0)
        
        # Save plan
        output_file = 'reassignment-plan.json'
        try:
            with open(output_file, 'w') as f:
                json.dump(plan, f, indent=2)
            log(f"Plan saved to {output_file}")
            log(f"Total partitions to move: {moved_count}")
        except Exception as e:
            log(f"Failed to save plan: {e}", "ERROR")
            sys.exit(1)
        
        log("=== Planning completed successfully ===")
        log(f"Next step: Execute reassignment with kafka-reassign-partitions.sh")
        
    except KeyboardInterrupt:
        log("\nOperation cancelled by user", "WARN")
        sys.exit(0)
    except Exception as e:
        log(f"Unexpected error: {e}", "ERROR")
        sys.exit(1)
    finally:
        if admin_client:
            admin_client.close()
            log("Admin client connection closed")

if __name__ == "__main__":
    main()
