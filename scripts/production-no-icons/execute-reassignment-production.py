#!/usr/bin/env python3
"""
Kafka Partition Reassignment Executor
Executes and monitors partition reassignment in production environments
"""

import subprocess
import json
import time
import os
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

def get_all_partitions():
    """Retrieves current state of all partitions"""
    log("Fetching topic list from cluster")
    cmd = "docker exec kafka-1 kafka-topics --list --bootstrap-server kafka-1:9092"
    topics_out, code = run(cmd)
    
    if code != 0:
        log("Failed to list topics", "ERROR")
        return None
    
    topics = [t.strip() for t in topics_out.split('\n') if t and not t.startswith('__')]
    log(f"Found {len(topics)} topics to process")
    
    partitions_state = {}
    processed = 0
    
    for topic in topics:
        processed += 1
        if processed % 10 == 0:
            log(f"Processing topic {processed}/{len(topics)}: {topic}")
        
        cmd = f"docker exec kafka-1 kafka-topics --describe --topic {topic} --bootstrap-server kafka-1:9092"
        out, code = run(cmd)
        
        if code != 0:
            log(f"Failed to describe topic {topic}", "WARN")
            continue
        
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
                    key = f"{topic}:{partition_num}"
                    partitions_state[key] = replicas
    
    log(f"Successfully retrieved state for {len(partitions_state)} partitions")
    return partitions_state

def check_completion(plan_file, current_state):
    """Verifies if reassignment plan is completed"""
    with open(plan_file) as f:
        plan = json.load(f)
    
    total = len(plan['partitions'])
    completed = 0
    mismatches = []
    
    for p in plan['partitions']:
        key = f"{p['topic']}:{p['partition']}"
        current = current_state.get(key, [])
        expected = sorted(p['replicas'])
        
        if sorted(current) == expected:
            completed += 1
        else:
            mismatches.append({
                'partition': key,
                'expected': expected,
                'current': current
            })
    
    return completed, total, mismatches

def main():
    log("=== Kafka Partition Reassignment Executor ===")
    
    # Validate plan file
    plan_file = 'reassignment-plan.json'
    if not os.path.exists(plan_file):
        log(f"Plan file '{plan_file}' not found", "ERROR")
        sys.exit(1)
    
    # Load and validate plan
    try:
        with open(plan_file) as f:
            plan = json.load(f)
    except Exception as e:
        log(f"Failed to parse plan file: {e}", "ERROR")
        sys.exit(1)
    
    partition_count = len(plan['partitions'])
    topic_count = len(set(p['topic'] for p in plan['partitions']))
    
    log(f"Plan loaded: {partition_count} partitions across {topic_count} topics")
    
    # Confirm execution
    print("\nWARNING: This will initiate partition reassignment across the cluster.")
    print("Data will be replicated between brokers. This may impact cluster performance.")
    confirm = input("\nProceed with execution? (yes/no): ").strip().lower()
    
    if confirm != 'yes':
        log("Execution cancelled by user", "INFO")
        sys.exit(0)
    
    # Copy plan to container
    log("Copying reassignment plan to kafka-1 container")
    _, code = run(f"docker cp {plan_file} kafka-1:/tmp/{plan_file}")
    
    if code != 0:
        log("Failed to copy plan file to container", "ERROR")
        sys.exit(1)
    
    # Execute reassignment
    log("Executing partition reassignment")
    cmd = f"""docker exec kafka-1 kafka-reassign-partitions \
        --bootstrap-server kafka-1:9092 \
        --reassignment-json-file /tmp/{plan_file} \
        --execute"""
    
    out, code = run(cmd)
    
    if code != 0:
        log("Reassignment execution failed", "ERROR")
        log(out, "ERROR")
        sys.exit(1)
    
    log("Reassignment initiated successfully")
    log(out)
    
    # Monitor completion
    log("Starting reassignment monitoring")
    log("Initial wait period: 10 seconds")
    time.sleep(10)
    
    max_attempts = 60  # 60 attempts * 15 seconds = 15 minutes
    check_interval = 15
    
    for attempt in range(1, max_attempts + 1):
        log(f"Verification attempt {attempt}/{max_attempts}")
        
        current_state = get_all_partitions()
        
        if current_state is None:
            log("Failed to retrieve cluster state", "ERROR")
            sys.exit(1)
        
        completed, total, mismatches = check_completion(plan_file, current_state)
        completion_pct = (completed / total * 100) if total > 0 else 0
        
        log(f"Progress: {completed}/{total} partitions ({completion_pct:.1f}%)")
        
        if completed == total:
            log("=== Reassignment completed successfully ===", "INFO")
            log(f"All {total} partitions have been moved to target brokers")
            sys.exit(0)
        
        if attempt < max_attempts:
            remaining_time = (max_attempts - attempt) * check_interval
            log(f"Waiting {check_interval} seconds before next check (max {remaining_time}s remaining)")
            time.sleep(check_interval)
    
    # Timeout reached
    log("=== Reassignment did not complete within timeout ===", "WARN")
    log(f"Status: {completed}/{total} partitions completed ({completion_pct:.1f}%)")
    log(f"Remaining: {len(mismatches)} partitions still pending")
    
    if mismatches:
        log("Sample of pending partitions (first 5):", "WARN")
        for mismatch in mismatches[:5]:
            log(f"  {mismatch['partition']}: expected {mismatch['expected']}, current {mismatch['current']}", "WARN")
    
    log("Reassignment may still be in progress. Monitor manually with kafka-reassign-partitions --verify")
    sys.exit(1)

if __name__ == "__main__":
    main()
