#!/usr/bin/env python3
"""
Kafka Partition Reassignment Planner
Generates reassignment plan for moving partitions between brokers
"""

import subprocess
import json
import sys
from datetime import datetime

def log(message, level="INFO"):
    """Logs message with timestamp"""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] [{level}] {message}")
    sys.stdout.flush()

def run(cmd):
    """Executes shell command"""
    result = subprocess.run(cmd, capture_output=True, text=True, shell=True)
    return result.stdout, result.returncode

def get_topics():
    """Retrieves all topics except internal ones"""
    log("Fetching topic list from cluster")
    cmd = "docker exec kafka-1 kafka-topics --list --bootstrap-server kafka-1:9092"
    out, code = run(cmd)
    
    if code != 0:
        log("Failed to list topics", "ERROR")
        sys.exit(1)
    
    topics = [t.strip() for t in out.split('\n') if t.strip() and not t.startswith('__')]
    log(f"Found {len(topics)} topics")
    return topics

def get_partitions(topic):
    """Retrieves partitions for a topic"""
    cmd = f"docker exec kafka-1 kafka-topics --describe --topic {topic} --bootstrap-server kafka-1:9092"
    out, code = run(cmd)
    
    if code != 0:
        log(f"Failed to describe topic {topic}", "WARN")
        return []
    
    partitions = []
    for line in out.split('\n'):
        if '\tPartition:' in line or line.strip().startswith('Partition:'):
            if '\t' in line:
                parts = [p.strip() for p in line.split('\t') if p.strip()]
            else:
                parts = line.split()
            
            partition_num = None
            replicas = []
            
            for part in parts:
                if part.startswith('Partition:'):
                    partition_num = int(part.split(':')[1].strip())
                elif part.startswith('Replicas:'):
                    replicas_str = part.split(':')[1].strip()
                    replicas = [int(r.strip()) for r in replicas_str.split(',') if r.strip()]
            
            if partition_num is not None and replicas:
                partitions.append((partition_num, replicas))
    
    return partitions

def analyze_distribution(topics):
    """Analyzes partition distribution across brokers"""
    log("Analyzing partition distribution")
    counts = {}
    total = len(topics)
    
    for i, topic in enumerate(topics, 1):
        if i % 10 == 0 or i == total:
            log(f"Processing topic {i}/{total}")
        
        for _, replicas in get_partitions(topic):
            for broker in replicas:
                counts[broker] = counts.get(broker, 0) + 1
    
    log("Current replica distribution:")
    for broker in sorted(counts.keys()):
        log(f"  Broker {broker}: {counts[broker]} replicas")
    
    return counts

def create_plan(topics, source_broker, target_broker):
    """Creates reassignment plan"""
    log(f"Creating reassignment plan: Broker {source_broker} -> Broker {target_broker}")
    
    plan = {"version": 1, "partitions": []}
    total = len(topics)
    moved_count = 0
    
    for i, topic in enumerate(topics, 1):
        if i % 10 == 0 or i == total:
            log(f"Planning topic {i}/{total}: {topic}")
        
        for partition, replicas in get_partitions(topic):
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
    
    # Get topics
    topics = get_topics()
    
    if not topics:
        log("No topics found", "ERROR")
        sys.exit(1)
    
    # Analyze distribution
    distribution = analyze_distribution(topics)
    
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
    plan, moved_count = create_plan(topics, source, target)
    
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
    log(f"Next step: Execute reassignment with execute-reassignment.py")

if __name__ == "__main__":
    main()
