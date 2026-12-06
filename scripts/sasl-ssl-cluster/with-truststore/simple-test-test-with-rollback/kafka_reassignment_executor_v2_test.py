#!/usr/bin/env python3
"""
Kafka Partition Reassignment Executor V2 - TEST MODE
Features:
- Test mode: Only executes 2 topics from the plan
- Automatic rollback plan creation (backup)
- Can revert changes if something goes wrong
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

PLAN_FILE = "reassignment-plan.json"
TEST_PLAN_FILE = "reassignment-plan-test.json"
ROLLBACK_PLAN_FILE = "reassignment-plan-rollback.json"

CHECK_INTERVAL = 30  # seconds between checks
MAX_HOURS = 2        # max monitoring time for test
STUCK_THRESHOLD = 10 # alert if no progress after X minutes

TEST_MODE = True     # Set to False to execute full plan
TEST_TOPICS_COUNT = 2  # Number of topics to test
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
    log(f"Full plan: {partitions} partitions across {topics} topics")
    
    return plan

def get_current_assignments(admin, topics):
    """Get current partition assignments for specific topics"""
    log(f"Getting current assignments for {len(topics)} topics...")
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

def create_rollback_plan(admin, original_plan, test_mode=False):
    """Create rollback plan to revert changes"""
    log("Creating rollback plan...")
    
    # Get topics from the plan
    if test_mode:
        # Only topics in test plan
        topics = list(set(p['topic'] for p in original_plan['partitions']))[:TEST_TOPICS_COUNT]
        log(f"Rollback for TEST mode: {len(topics)} topics")
    else:
        topics = list(set(p['topic'] for p in original_plan['partitions']))
        log(f"Rollback for FULL plan: {len(topics)} topics")
    
    # Get current assignments (before reassignment)
    current_assignments = get_current_assignments(admin, topics)
    
    # Create rollback plan with current assignments
    rollback = {"version": 1, "partitions": []}
    
    for partition in original_plan['partitions']:
        topic = partition['topic']
        partition_num = partition['partition']
        
        # Skip if not in test topics (for test mode)
        if test_mode and topic not in topics:
            continue
        
        key = f"{topic}:{partition_num}"
        if key in current_assignments:
            rollback['partitions'].append({
                "topic": topic,
                "partition": partition_num,
                "replicas": current_assignments[key],
                "log_dirs": ["any"] * len(current_assignments[key])
            })
    
    # Save rollback plan
    rollback_file = ROLLBACK_PLAN_FILE
    with open(rollback_file, 'w') as f:
        json.dump(rollback, f, indent=2)
    
    log(f"✓ Rollback plan saved: {rollback_file}")
    log(f"  {len(rollback['partitions'])} partitions can be reverted")
    
    return rollback_file

def create_test_plan(original_plan):
    """Create a test plan with only N topics"""
    log(f"Creating TEST plan with {TEST_TOPICS_COUNT} topics...")
    
    # Get first N topics from the plan
    all_topics = list(set(p['topic'] for p in original_plan['partitions']))
    test_topics = all_topics[:TEST_TOPICS_COUNT]
    
    log(f"Test topics selected: {', '.join(test_topics)}")
    
    # Filter partitions for test topics only
    test_plan = {"version": 1, "partitions": []}
    for partition in original_plan['partitions']:
        if partition['topic'] in test_topics:
            test_plan['partitions'].append(partition)
    
    # Save test plan
    with open(TEST_PLAN_FILE, 'w') as f:
        json.dump(test_plan, f, indent=2)
    
    partitions_count = len(test_plan['partitions'])
    log(f"✓ Test plan created: {TEST_PLAN_FILE}")
    log(f"  {partitions_count} partitions in test plan")
    
    return test_plan, TEST_PLAN_FILE

def execute_reassignment(plan_file):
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
    
    # Execute reassignment with SSL validation disabled via JVM options
    log(f"Executing reassignment from {plan_file}...")
    tool = f"{CONFLUENT_HOME}/bin/kafka-reassign-partitions"
    
    if not os.path.exists(tool):
        log(f"ERROR: Tool not found at {tool}")
        log("Update CONFLUENT_HOME in the script!")
        sys.exit(1)
    
    # Set KAFKA_OPTS environment variable to disable SSL validation
    env = os.environ.copy()
    env['KAFKA_OPTS'] = '-Djavax.net.ssl.trustStore= -Djavax.net.ssl.trustStorePassword= -Djdk.tls.client.protocols=TLSv1.2'
    
    cmd = [
        tool,
        "--bootstrap-server", BOOTSTRAP_SERVERS,
        "--command-config", props_file,
        "--reassignment-json-file", plan_file,
        "--execute"
    ]
    
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, timeout=120, env=env)
    
    log(result.stdout)
    
    if result.returncode != 0:
        log(f"ERROR: Execution failed!")
        log(result.stderr)
        sys.exit(1)
    
    log("✓ Reassignment started successfully")
    return props_file

def get_current_state(admin, topics_filter=None):
    """Get current partition assignments"""
    topics = [t for t in admin.list_topics() if not t.startswith('_')]
    
    # Filter to specific topics if provided
    if topics_filter:
        topics = [t for t in topics if t in topics_filter]
    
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

def monitor(admin, plan, topics_filter=None):
    """Monitor reassignment until completion"""
    max_hours = MAX_HOURS if TEST_MODE else 4
    log(f"Starting monitoring (max {max_hours} hours)...")
    log(f"Will alert if no progress for {STUCK_THRESHOLD} minutes")
    log(f"Waiting {CHECK_INTERVAL}s before first check...")
    time.sleep(CHECK_INTERVAL)
    
    max_checks = int((max_hours * 3600) / CHECK_INTERVAL)
    last_completed = 0
    checks_without_progress = 0
    max_stuck_checks = int((STUCK_THRESHOLD * 60) / CHECK_INTERVAL)
    
    for check in range(1, max_checks + 1):
        log(f"Check {check}/{max_checks}")
        
        state = get_current_state(admin, topics_filter)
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
                checks_without_progress = 0
        else:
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
    if TEST_MODE:
        log("Kafka Partition Reassignment Executor V2 - TEST MODE")
        log(f"Will execute ONLY {TEST_TOPICS_COUNT} topics as a test")
    else:
        log("Kafka Partition Reassignment Executor V2 - FULL MODE")
    log("="*60)
    
    # 1. Load original plan
    original_plan = load_plan()
    
    # 2. Connect to Kafka
    admin = connect_kafka()
    log("✓ Connected to cluster")
    
    # 3. Determine which plan to use
    if TEST_MODE:
        # Create test plan with only N topics
        test_plan, plan_to_execute = create_test_plan(original_plan)
        plan_obj = test_plan
        test_topics = list(set(p['topic'] for p in test_plan['partitions']))
        topics_filter = test_topics
    else:
        # Use full plan
        plan_to_execute = PLAN_FILE
        plan_obj = original_plan
        topics_filter = None
    
    # 4. Create rollback plan BEFORE making changes
    rollback_file = create_rollback_plan(admin, plan_obj, test_mode=TEST_MODE)
    
    # 5. Show summary and confirm
    print("\n" + "="*60)
    if TEST_MODE:
        print(f"⚠ TEST MODE: Only {len(plan_obj['partitions'])} partitions will be moved")
        print(f"⚠ Test topics: {', '.join(test_topics)}")
    else:
        print(f"⚠ FULL MODE: {len(plan_obj['partitions'])} partitions will be moved")
    print(f"✓ Rollback plan created: {rollback_file}")
    print("="*60)
    
    confirm = input("\nType YES to continue: ")
    
    if confirm != "YES":
        log("Cancelled")
        admin.close()
        sys.exit(0)
    
    # 6. Execute reassignment
    try:
        execute_reassignment(plan_to_execute)
        
        # 7. Monitor
        success = monitor(admin, plan_obj, topics_filter)
        
        if success:
            log("\n" + "="*60)
            if TEST_MODE:
                log("✓ TEST COMPLETED SUCCESSFULLY")
                log(f"✓ {TEST_TOPICS_COUNT} topics reassigned successfully")
                log("\nNext steps:")
                log("  1. Verify the test topics are working correctly")
                log("  2. If OK: Set TEST_MODE = False and run for all topics")
                log(f"  3. If PROBLEM: Run rollback with {rollback_file}")
            else:
                log("✓ FULL REASSIGNMENT COMPLETED")
                log(f"✓ All partitions reassigned successfully")
                log(f"\nRollback available at: {rollback_file}")
            log("="*60)
        
        admin.close()
        sys.exit(0 if success else 1)
        
    except KeyboardInterrupt:
        log("\n⚠ Interrupted - reassignment continues on cluster")
        log(f"⚠ Rollback plan available: {rollback_file}")
        admin.close()
        sys.exit(0)
    except Exception as e:
        log(f"ERROR: {e}")
        log(f"⚠ Rollback plan available: {rollback_file}")
        admin.close()
        sys.exit(1)

if __name__ == "__main__":
    main()
