#!/usr/bin/env python3
"""
Kafka Partition Reassignment Executor
Executes and monitors partition reassignment in production environments
Adapted for real Kafka clusters with SASL_SSL authentication
"""

from kafka.admin import KafkaAdminClient, NewPartitions
import json
import time
import os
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
            request_timeout_ms=30000,
            api_version_auto_timeout_ms=10000
        )
        log("Successfully connected to Kafka cluster")
        return admin_client
    except Exception as e:
        log(f"Failed to connect to Kafka cluster: {e}", "ERROR")
        sys.exit(1)

def get_all_partitions(admin_client):
    """Retrieves current state of all partitions from the cluster"""
    log("Fetching partition states from cluster")

    try:
        # Get all topics
        all_topics = admin_client.list_topics()
        topics = [t for t in all_topics if not t.startswith('_')]
        log(f"Found {len(topics)} topics to process")

        partitions_state = {}
        processed = 0

        # Process topics in batches for better performance
        batch_size = 50
        for i in range(0, len(topics), batch_size):
            batch = topics[i:i + batch_size]
            processed += len(batch)
            
            if processed % 100 == 0 or processed == len(topics):
                log(f"Processing topics {processed}/{len(topics)}")
            
            try:
                topics_descriptions = admin_client.describe_topics(batch)
                
                for topic_desc in topics_descriptions:
                    topic = topic_desc['topic']
                    partitions = topic_desc['partitions']
                    
                    for partition in partitions:
                        partition_num = partition['partition']
                        replicas = partition['replicas']
                        key = f"{topic}:{partition_num}"
                        partitions_state[key] = replicas
                        
            except Exception as e:
                log(f"Warning: Failed to describe batch: {e}", "WARN")
                # Try individual topics in the failed batch
                for topic in batch:
                    try:
                        topic_desc = admin_client.describe_topics([topic])[0]
                        partitions = topic_desc['partitions']
                        for partition in partitions:
                            partition_num = partition['partition']
                            replicas = partition['replicas']
                            key = f"{topic}:{partition_num}"
                            partitions_state[key] = replicas
                    except Exception as e2:
                        log(f"Failed to describe topic {topic}: {e2}", "WARN")
        
        log(f"Successfully retrieved state for {len(partitions_state)} partitions")
        return partitions_state
        
    except Exception as e:
        log(f"Failed to retrieve partition states: {e}", "ERROR")
        return None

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

def execute_reassignment_via_kafka_tools(plan_file, bootstrap_servers, username, password):
    """
    Executes reassignment using kafka-reassign-partitions.sh command line tool
    This is the recommended approach as kafka-python doesn't have direct reassignment API
    """
    import subprocess
    
    log("Executing partition reassignment via kafka-reassign-partitions.sh")
    
    # Create JAAS config file for authentication
    jaas_config = f"""KafkaClient {{
    org.apache.kafka.common.security.scram.ScramLoginModule required
    username="{username}"
    password="{password}";
}};"""
    
    jaas_file = "/tmp/kafka_jaas.conf"
    try:
        with open(jaas_file, 'w') as f:
            f.write(jaas_config)
        log(f"Created JAAS config file: {jaas_file}")
    except Exception as e:
        log(f"Failed to create JAAS config: {e}", "ERROR")
        return False
    
    # Create client properties file
    client_props = f"""bootstrap.servers={bootstrap_servers}
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="{username}" password="{password}";
ssl.endpoint.identification.algorithm=
"""
    
    props_file = "/tmp/kafka_client.properties"
    try:
        with open(props_file, 'w') as f:
            f.write(client_props)
        log(f"Created client properties file: {props_file}")
    except Exception as e:
        log(f"Failed to create client properties: {e}", "ERROR")
        return False
    
    # Execute reassignment
    cmd = [
        "kafka-reassign-partitions.sh",
        "--bootstrap-server", bootstrap_servers,
        "--command-config", props_file,
        "--reassignment-json-file", plan_file,
        "--execute"
    ]
    
    try:
        log(f"Running command: {' '.join(cmd)}")
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
        
        log(f"Command output:\n{result.stdout}")
        if result.stderr:
            log(f"Command stderr:\n{result.stderr}", "WARN")
        
        if result.returncode != 0:
            log(f"Command failed with return code {result.returncode}", "ERROR")
            return False
        
        log("Reassignment command executed successfully")
        return True
        
    except subprocess.TimeoutExpired:
        log("Command timed out after 120 seconds", "ERROR")
        return False
    except FileNotFoundError:
        log("kafka-reassign-partitions.sh not found in PATH", "ERROR")
        log("Please ensure Kafka tools are installed and in your PATH", "ERROR")
        return False
    except Exception as e:
        log(f"Failed to execute reassignment: {e}", "ERROR")
        return False
    finally:
        # Cleanup temp files
        try:
            if os.path.exists(jaas_file):
                os.remove(jaas_file)
            if os.path.exists(props_file):
                os.remove(props_file)
        except:
            pass

def main():
    log("=== Kafka Partition Reassignment Executor ===")
    
    # Example configuration. Keep it consistent with the planner.
    bootstrap_servers = "broker-1.example.com:9093,broker-2.example.com:9093"
    username = "example-user"
    password = "example-sasl-password"
    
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
    
    # Show sample of what will be moved
    log("Sample of partitions to be reassigned (first 5):")
    for p in plan['partitions'][:5]:
        log(f"  {p['topic']}:{p['partition']} -> brokers {p['replicas']}")
    
    if partition_count > 5:
        log(f"  ... and {partition_count - 5} more partitions")
    
    # Confirm execution
    print("\n" + "="*70)
    print("WARNING: This will initiate partition reassignment across the cluster.")
    print("Data will be replicated between brokers.")
    print("This may impact cluster performance and will take significant time")
    print(f"for {partition_count} partitions across {topic_count} topics.")
    print("="*70)
    confirm = input("\nProceed with execution? (type 'YES' to confirm): ").strip()
    
    if confirm != 'YES':
        log("Execution cancelled by user", "INFO")
        sys.exit(0)
    
    # Create admin client
    admin_client = None
    
    try:
        admin_client = create_admin_client(bootstrap_servers, username, password)
        
        # Execute reassignment using Kafka tools
        log("Initiating partition reassignment...")
        success = execute_reassignment_via_kafka_tools(
            plan_file, 
            bootstrap_servers, 
            username, 
            password
        )
        
        if not success:
            log("Failed to initiate reassignment", "ERROR")
            log("You may need to execute manually using:", "INFO")
            log(f"  kafka-reassign-partitions.sh --bootstrap-server {bootstrap_servers} \\", "INFO")
            log(f"    --command-config <properties-file> \\", "INFO")
            log(f"    --reassignment-json-file {plan_file} \\", "INFO")
            log(f"    --execute", "INFO")
            sys.exit(1)
        
        log("Reassignment initiated successfully")
        
        # Monitor completion
        log("Starting reassignment monitoring")
        log("Initial wait period: 30 seconds")
        time.sleep(30)

        # For 700+ topics, this could take hours
        # Adjust max_attempts and check_interval based on your needs
        max_attempts = 240  # 240 attempts * 30 seconds = 2 hours
        check_interval = 30

        log(f"Will monitor for up to {max_attempts * check_interval / 3600:.1f} hours")

        for attempt in range(1, max_attempts + 1):
            log(f"Verification attempt {attempt}/{max_attempts}")

            current_state = get_all_partitions(admin_client)

            if current_state is None:
                log("Failed to retrieve cluster state", "ERROR")
                sys.exit(1)

            completed, total, mismatches = check_completion(plan_file, current_state)
            completion_pct = (completed / total * 100) if total > 0 else 0
            
            log(f"Progress: {completed}/{total} partitions ({completion_pct:.1f}%)")
            
            if completed == total:
                log("="*70, "INFO")
                log("=== Reassignment completed successfully ===", "INFO")
                log(f"All {total} partitions have been moved to target brokers")
                log("="*70, "INFO")
                sys.exit(0)
            
            if attempt < max_attempts:
                remaining_time = (max_attempts - attempt) * check_interval
                remaining_hours = remaining_time / 3600
                log(f"Waiting {check_interval} seconds before next check ({remaining_hours:.1f} hours max remaining)")
                time.sleep(check_interval)
        
        # Timeout reached
        log("="*70, "WARN")
        log("=== Reassignment did not complete within timeout ===", "WARN")
        log(f"Status: {completed}/{total} partitions completed ({completion_pct:.1f}%)")
        log(f"Remaining: {len(mismatches)} partitions still pending")
        log("="*70, "WARN")
        
        if mismatches:
            log("Sample of pending partitions (first 10):", "WARN")
            for mismatch in mismatches[:10]:
                log(f"  {mismatch['partition']}: expected {mismatch['expected']}, current {mismatch['current']}", "WARN")
        
        log("\nReassignment is likely still in progress. You can:")
        log("  1. Run this script again to continue monitoring")
        log("  2. Check status manually with kafka-reassign-partitions.sh --verify")
        log("  3. Check Kafka broker logs for reassignment progress")
        sys.exit(1)
        
    except KeyboardInterrupt:
        log("\nMonitoring interrupted by user", "WARN")
        log("Note: Reassignment will continue in the background on the cluster")
        log("Run this script again to resume monitoring, or use --verify to check status")
        sys.exit(0)
    except Exception as e:
        log(f"Unexpected error: {e}", "ERROR")
        import traceback
        log(traceback.format_exc(), "ERROR")
        sys.exit(1)
    finally:
        if admin_client:
            admin_client.close()
            log("Admin client connection closed")

if __name__ == "__main__":
    main()
