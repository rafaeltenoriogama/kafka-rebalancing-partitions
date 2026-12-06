#!/usr/bin/env python3
"""
Kafka Partition Reassignment Executor V3 - ROLLBACK MODE
Reverts partitions back to their original brokers using the rollback plan
"""

from kafka.admin import KafkaAdminClient
import json
import time
import os
import sys
import ssl
import subprocess
from datetime import datetime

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

# Rollback file - will auto-detect which one to use
ROLLBACK_PLAN_FILE_TEST = "reassignment-plan-rollback.json"        # From V2 test
ROLLBACK_PLAN_FILE_FULL = "reassignment-plan-rollback-full.json"  # From V1 full execution

CHECK_INTERVAL = 30  # seconds between checks
MAX_HOURS = 2        # max monitoring time
STUCK_THRESHOLD = 10 # alert if no progress after X minutes
# ============================================================================

def log(msg):
    """Simple log with timestamp"""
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

def load_rollback_plan():
    """Load and validate rollback plan - auto-detect which file to use"""
    
    # Check which rollback file exists
    rollback_file = None
    
    if os.path.exists(ROLLBACK_PLAN_FILE_FULL):
        rollback_file = ROLLBACK_PLAN_FILE_FULL
        log(f"Found FULL rollback plan: {rollback_file}")
    elif os.path.exists(ROLLBACK_PLAN_FILE_TEST):
        rollback_file = ROLLBACK_PLAN_FILE_TEST
        log(f"Found TEST rollback plan: {rollback_file}")
    else:
        log(f"ERROR: No rollback plan found!")
        log(f"  Looked for: {ROLLBACK_PLAN_FILE_FULL}")
        log(f"  Looked for: {ROLLBACK_PLAN_FILE_TEST}")
        log("You need to run V1 or V2 script first to generate a rollback plan.")
        sys.exit(1)
    
    log(f"Loading rollback plan from {rollback_file}...")
    
    with open(rollback_file) as f:
        plan = json.load(f)
    
    if 'partitions' not in plan or len(plan['partitions']) == 0:
        log("ERROR: Rollback plan is empty or invalid!")
        sys.exit(1)
    
    partitions = len(plan['partitions'])
    topics = len(set(p['topic'] for p in plan['partitions']))
    log(f"Rollback plan: {partitions} partitions across {topics} topics")
    
    # Show which topics will be rolled back
    topic_list = sorted(set(p['topic'] for p in plan['partitions']))
    if len(topic_list) <= 10:
        log(f"Topics to rollback: {', '.join(topic_list)}")
    else:
        log(f"Topics to rollback: {', '.join(topic_list[:10])} ... and {len(topic_list)-10} more")
    
    return plan, rollback_file

def get_current_assignments(admin, plan):
    """Get current partition assignments for topics in the plan"""
    log("Getting current partition assignments...")
    
    topics = list(set(p['topic'] for p in plan['partitions']))
    current = {}
    
    try:
        topics_desc = admin.describe_topics(topics)
        for topic_desc in topics_desc:
            topic = topic_desc['topic']
            for part in topic_desc['partitions']:
                partition_num = part['partition']
                replicas = part['replicas']
                key = f"{topic}:{partition_num}"
                current[key] = replicas
    except Exception as e:
        log(f"ERROR getting current assignments: {e}")
        sys.exit(1)
    
    return current

def show_rollback_details(plan, current_assignments):
    """Show what will change during rollback"""
    log("\nROLLBACK DETAILS:")
    log("="*70)
    
    changes_count = 0
    already_correct = 0
    
    for partition in plan['partitions'][:10]:  # Show first 10 as sample
        topic = partition['topic']
        partition_num = partition['partition']
        target_replicas = partition['replicas']
        
        key = f"{topic}:{partition_num}"
        current = current_assignments.get(key, [])
        
        if sorted(current) != sorted(target_replicas):
            log(f"  {topic}:{partition_num}")
            log(f"    Current:  {current}")
            log(f"    Rollback: {target_replicas}")
            changes_count += 1
        else:
            already_correct += 1
    
    total = len(plan['partitions'])
    if total > 10:
        log(f"  ... and {total - 10} more partitions")
    
    log("="*70)
    log(f"Total partitions: {total}")
    log(f"Need rollback: {changes_count}")
    log(f"Already correct: {already_correct}")
    log("="*70)

def execute_rollback(rollback_file):
    """Execute the rollback using Confluent tools"""
    log("\nCreating client properties...")
    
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
    
    props_file = "/tmp/kafka_client_rollback.properties"
    with open(props_file, 'w') as f:
        f.write(props)
    os.chmod(props_file, 0o600)
    
    # Execute rollback
    log(f"Executing ROLLBACK from {rollback_file}...")
    tool = f"{CONFLUENT_HOME}/bin/kafka-reassign-partitions"
    
    if not os.path.exists(tool):
        log(f"ERROR: Tool not found at {tool}")
        log("Update CONFLUENT_HOME in the script!")
        sys.exit(1)
    
    cmd = [
        tool,
        "--bootstrap-server", BOOTSTRAP_SERVERS,
        "--command-config", props_file,
        "--reassignment-json-file", rollback_file,
        "--execute"
    ]
    
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, timeout=120)
    
    log(result.stdout)
    
    if result.returncode != 0:
        log(f"ERROR: Rollback execution failed!")
        log(result.stderr)
        sys.exit(1)
    
    log("✓ Rollback started successfully")
    return props_file

def get_current_state(admin, topics_filter):
    """Get current partition assignments for specific topics"""
    state = {}
    
    try:
        for topic_desc in admin.describe_topics(topics_filter):
            topic = topic_desc['topic']
            for part in topic_desc['partitions']:
                key = f"{topic}:{part['partition']}"
                state[key] = sorted(part['replicas'])
    except:
        pass
    
    return state

def check_progress(plan, current_state):
    """Check rollback progress"""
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
    """Monitor rollback until completion"""
    log(f"\nStarting rollback monitoring (max {MAX_HOURS} hours)...")
    log(f"Will alert if no progress for {STUCK_THRESHOLD} minutes")
    log(f"Waiting {CHECK_INTERVAL}s before first check...")
    time.sleep(CHECK_INTERVAL)
    
    # Get topics to monitor
    topics_filter = list(set(p['topic'] for p in plan['partitions']))
    
    max_checks = int((MAX_HOURS * 3600) / CHECK_INTERVAL)
    last_completed = 0
    checks_without_progress = 0
    max_stuck_checks = int((STUCK_THRESHOLD * 60) / CHECK_INTERVAL)
    
    for check in range(1, max_checks + 1):
        log(f"Check {check}/{max_checks}")
        
        state = get_current_state(admin, topics_filter)
        completed, total = check_progress(plan, state)
        pct = (completed / total * 100) if total > 0 else 0
        
        log(f"Rollback Progress: {completed}/{total} ({pct:.1f}%)")
        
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
                log("Rollback is still running, continuing to monitor...")
                log("="*60)
                checks_without_progress = 0
        else:
            if checks_without_progress > 0:
                log(f"✓ Progress resumed (was stuck for {(checks_without_progress * CHECK_INTERVAL) / 60:.1f} min)")
            checks_without_progress = 0
            last_completed = completed
        
        if completed == total:
            log("\n" + "="*60)
            log("✓ ROLLBACK COMPLETED SUCCESSFULLY!")
            log("="*60)
            log("All partitions have been reverted to their original brokers")
            log("="*60)
            return True
        
        if check < max_checks:
            time.sleep(CHECK_INTERVAL)
    
    log("\n⚠ Timeout reached - rollback still in progress")
    log(f"Final: {completed}/{total} ({pct:.1f}%)")
    return False

def main():
    log("="*70)
    log("Kafka Partition Reassignment Executor V3 - ROLLBACK MODE")
    log("="*70)
    log("This script will REVERT partitions back to their original brokers")
    log("="*70)
    
    # 1. Load rollback plan (auto-detect which file)
    rollback_plan, rollback_file = load_rollback_plan()
    
    # 2. Connect to Kafka
    admin = connect_kafka()
    log("✓ Connected to cluster")
    
    # 3. Get current assignments
    current_assignments = get_current_assignments(admin, rollback_plan)
    
    # 4. Show what will be rolled back
    show_rollback_details(rollback_plan, current_assignments)
    
    # 5. Confirm rollback
    print("\n" + "="*70)
    print("⚠ WARNING: This will REVERT partitions to their ORIGINAL state")
    print("⚠ This will UNDO the changes made by the previous reassignment")
    print("="*70)
    print(f"Rollback file: {rollback_file}")
    print(f"Topics affected: {len(set(p['topic'] for p in rollback_plan['partitions']))}")
    print(f"Partitions to rollback: {len(rollback_plan['partitions'])}")
    print("="*70)
    
    confirm = input("\nType YES to execute rollback: ")
    
    if confirm != "YES":
        log("Rollback cancelled")
        admin.close()
        sys.exit(0)
    
    # 6. Execute rollback
    try:
        execute_rollback(rollback_file)
        
        # 7. Monitor rollback
        success = monitor(admin, rollback_plan)
        
        if success:
            log("\n" + "="*70)
            log("✓ ROLLBACK COMPLETED SUCCESSFULLY")
            log("="*70)
            log("All partitions have been reverted to their original state")
            log("You can now verify your topics are working correctly")
            log("="*70)
        else:
            log("\n" + "="*70)
            log("⚠ Rollback monitoring timed out")
            log("="*70)
            log("The rollback may still be in progress on the cluster")
            log("Check manually or run this script again to continue monitoring")
            log("="*70)
        
        admin.close()
        sys.exit(0 if success else 1)
        
    except KeyboardInterrupt:
        log("\n⚠ Interrupted - rollback continues on cluster")
        admin.close()
        sys.exit(0)
    except Exception as e:
        log(f"\nERROR: {e}")
        import traceback
        log(traceback.format_exc())
        admin.close()
        sys.exit(1)

if __name__ == "__main__":
    main()
