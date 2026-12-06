#!/usr/bin/env python3
"""
Simple Kafka Partition Reassignment Executor for Confluent 7.9
Just: Connect -> Check JSON -> Execute -> Monitor
"""

from kafka.admin import KafkaAdminClient
import json
import time
import os
import sys
import ssl
import subprocess

# ============================================================================
# CONFIGURATION - MODIFY THESE
# ============================================================================
BOOTSTRAP_SERVERS = "broker-1.example.com:9093,broker-2.example.com:9093"
USERNAME = "example-user"
PASSWORD = "example-sasl-password"
CONFLUENT_HOME = "/path/to/confluent"

# SSL Truststore Configuration
TRUSTSTORE_LOCATION = "/path/to/kafka.truststore.jks"
TRUSTSTORE_PASSWORD = "example-truststore-password"

PLAN_FILE = "reassignment-plan.json"
CHECK_INTERVAL = 30  # seconds between checks
MAX_HOURS = 4        # max monitoring time
STUCK_THRESHOLD = 10 # alert if no progress after X minutes
# ============================================================================

def log(msg):
    """Simple log with timestamp"""
    from datetime import datetime
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}")
    sys.stdout.flush()

def connect_kafka():
    """Connect to Kafka cluster"""
    log("Connecting to Kafka...")
    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE
    
    return KafkaAdminClient(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-512",
        sasl_plain_username=USERNAME,
        sasl_plain_password=PASSWORD,
        ssl_context=ssl_context,
        request_timeout_ms=60000
    )

def load_plan():
    """Load and validate reassignment plan"""
    log(f"Loading plan from {PLAN_FILE}...")
    
    if not os.path.exists(PLAN_FILE):
        log(f"ERROR: {PLAN_FILE} not found!")
        sys.exit(1)
    
    with open(PLAN_FILE) as f:
        plan = json.load(f)
    
    partitions = len(plan['partitions'])
    topics = len(set(p['topic'] for p in plan['partitions']))
    log(f"Plan: {partitions} partitions across {topics} topics")
    
    return plan

def execute_reassignment():
    """Execute the reassignment using Confluent tools"""
    log("Creating client properties...")
    
    # Validate truststore exists
    if not os.path.exists(TRUSTSTORE_LOCATION):
        log(f"ERROR: Truststore not found at {TRUSTSTORE_LOCATION}")
        log("Please ensure the truststore file exists at the configured location")
        sys.exit(1)
    
    log(f"Using truststore: {TRUSTSTORE_LOCATION}")
    
    # Create temp properties file with SSL truststore
    props = f"""bootstrap.servers={BOOTSTRAP_SERVERS}
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="{USERNAME}" password="{PASSWORD}";

# SSL Truststore Configuration
ssl.truststore.location={TRUSTSTORE_LOCATION}
ssl.truststore.password={TRUSTSTORE_PASSWORD}
ssl.endpoint.identification.algorithm=
"""
    
    props_file = "/tmp/kafka_client.properties"
    with open(props_file, 'w') as f:
        f.write(props)
    os.chmod(props_file, 0o600)
    
    # Execute reassignment
    log("Executing reassignment...")
    tool = f"{CONFLUENT_HOME}/bin/kafka-reassign-partitions"
    
    if not os.path.exists(tool):
        log(f"ERROR: Tool not found at {tool}")
        log("Update CONFLUENT_HOME in the script!")
        sys.exit(1)
    
    cmd = [
        tool,
        "--bootstrap-server", BOOTSTRAP_SERVERS,
        "--command-config", props_file,
        "--reassignment-json-file", PLAN_FILE,
        "--execute"
    ]
    
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, timeout=120)
    
    log(result.stdout)
    
    if result.returncode != 0:
        log(f"ERROR: Execution failed!")
        log(result.stderr)
        sys.exit(1)
    
    log("✓ Reassignment started successfully")
    return props_file

def get_current_state(admin):
    """Get current partition assignments"""
    topics = [t for t in admin.list_topics() if not t.startswith('_')]
    state = {}
    
    # Process in batches
    for i in range(0, len(topics), 50):
        batch = topics[i:i+50]
        try:
            for topic_desc in admin.describe_topics(batch):
                topic = topic_desc['topic']
                for part in topic_desc['partitions']:
                    key = f"{topic}:{part['partition']}"
                    state[key] = sorted(part['replicas'])
        except:
            pass  # Skip failed topics
    
    return state

def check_progress(plan, current_state):
    """Check reassignment progress"""
    total = len(plan['partitions'])
    completed = 0
    
    for p in plan['partitions']:
        key = f"{p['topic']}:{p['partition']}"
        expected = sorted(p['replicas'])
        current = current_state.get(key, [])
        
        if current == expected:
            completed += 1
    
    return completed, total

def monitor(admin, plan):
    """Monitor reassignment until completion"""
    log(f"Starting monitoring (max {MAX_HOURS} hours)...")
    log(f"Will alert if no progress for {STUCK_THRESHOLD} minutes")
    log(f"Waiting {CHECK_INTERVAL}s before first check...")
    time.sleep(CHECK_INTERVAL)
    
    max_checks = int((MAX_HOURS * 3600) / CHECK_INTERVAL)
    last_completed = 0
    checks_without_progress = 0
    max_stuck_checks = int((STUCK_THRESHOLD * 60) / CHECK_INTERVAL)
    
    for check in range(1, max_checks + 1):
        log(f"Check {check}/{max_checks}")
        
        state = get_current_state(admin)
        completed, total = check_progress(plan, state)
        pct = (completed / total * 100) if total > 0 else 0
        
        log(f"Progress: {completed}/{total} ({pct:.1f}%)")
        
        # Check if stuck
        if completed == last_completed:
            checks_without_progress += 1
            stuck_minutes = (checks_without_progress * CHECK_INTERVAL) / 60
            
            if checks_without_progress >= max_stuck_checks:
                log("="*60)
                log(f"⚠ ALERT: NO PROGRESS FOR {stuck_minutes:.1f} MINUTES!")
                log("="*60)
                log("Possible causes:")
                log("  - Broker offline or slow")
                log("  - Network issues")
                log("  - Large partitions taking time")
                log("  - Reassignment throttled")
                log("Reassignment is still running, continuing to monitor...")
                log("="*60)
                # Reset counter after alerting
                checks_without_progress = 0
        else:
            # Progress detected, reset counter
            if checks_without_progress > 0:
                log(f"✓ Progress resumed (was stuck for {(checks_without_progress * CHECK_INTERVAL) / 60:.1f} min)")
            checks_without_progress = 0
            last_completed = completed
        
        if completed == total:
            log("="*60)
            log("✓ REASSIGNMENT COMPLETED!")
            log("="*60)
            return True
        
        if check < max_checks:
            time.sleep(CHECK_INTERVAL)
    
    log("⚠ Timeout reached - reassignment still in progress")
    log(f"Final: {completed}/{total} ({pct:.1f}%)")
    return False

def main():
    log("="*60)
    log("Kafka Partition Reassignment Executor")
    log("="*60)
    
    # 1. Load plan
    plan = load_plan()
    
    # 2. Confirm
    print("\n⚠ WARNING: This will move partitions between brokers")
    print(f"⚠ {len(plan['partitions'])} partitions will be reassigned")
    confirm = input("\nType YES to continue: ")
    
    if confirm != "YES":
        log("Cancelled")
        sys.exit(0)
    
    # 3. Execute
    try:
        execute_reassignment()
        
        # 4. Connect and monitor
        admin = connect_kafka()
        log("✓ Connected to cluster")
        
        success = monitor(admin, plan)
        
        admin.close()
        
        sys.exit(0 if success else 1)
        
    except KeyboardInterrupt:
        log("\n⚠ Interrupted - reassignment continues on cluster")
        sys.exit(0)
    except Exception as e:
        log(f"ERROR: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
