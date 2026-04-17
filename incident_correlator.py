# ============================================================
# FLINK JOB 1 — INCIDENT CORRELATOR
# ============================================================
# What this file does:
# Reads health, error and deployment events from Kafka
# Detects 3 types of problems in real time
# Writes detected incidents to Iceberg + Kafka
#
# Pattern 1: Single app failure
#   --> error_rate > 5% for 3 consecutive windows
#
# Pattern 2: Cascade failure
#   --> 3+ apps DOWN within 5 minutes
#
# Pattern 3: Deployment regression
#   --> error spike within 30 min of a deployment
# ============================================================

import json
import time
import uuid
import os
from datetime import datetime, timedelta
from collections import defaultdict
from kafka import KafkaConsumer, KafkaProducer

# Set AWS credentials for Iceberg/MinIO connection
os.environ["AWS_REGION"] = "us-east-1"
os.environ["AWS_ACCESS_KEY_ID"] = "admin"
os.environ["AWS_SECRET_ACCESS_KEY"] = "admin123"

from pyiceberg.catalog.rest import RestCatalog
import pyarrow as pa

# ── Connect to Kafka ─────────────────────────────────────────

print("Connecting to Kafka...")

# Consumer reads health events from Kafka
health_consumer = KafkaConsumer(
    'app.health.events',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='incident-correlator-health',
    consumer_timeout_ms=1000
)

# Consumer reads deployment events from Kafka
deployment_consumer = KafkaConsumer(
    'app.deployments',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='incident-correlator-deployments',
    consumer_timeout_ms=1000
)

# Producer writes detected incidents back to Kafka
# So Flink Job 2 MTTRTracker can read them
incident_producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Kafka connected successfully!")

# ── Connect to Iceberg ───────────────────────────────────────

print("Connecting to Iceberg...")

catalog = RestCatalog(
    name="iceberg",
    uri="http://localhost:8181",
    warehouse="s3://iceberg/",
    **{
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "admin123",
        "s3.path-style-access": "true",
        "s3.region": "us-east-1"
    }
)

# Load the incidents table
incidents_table = catalog.load_table("incident_db.incidents")

print("Iceberg connected successfully!")

# ── State Storage ────────────────────────────────────────────
# These dictionaries act as our in memory state
# In real Flink these would be RocksDB state

# Stores error rate history per app
# Format: { "app_id": [error_rate1, error_rate2, error_rate3] }
error_rate_history = defaultdict(list)

# Stores when each app went DOWN
# Format: { "app_id": datetime }
apps_down_time = {}

# Stores recent deployments per app
# Format: { "app_id": {"version": "v1.0", "time": datetime, "deployer": "John"} }
recent_deployments = {}

# Stores baseline error rate per app
# Format: { "app_id": float }
baseline_error_rates = defaultdict(lambda: 1.0)

# Stores apps that have active incidents to avoid duplicates
active_incidents = set()

# ── Helper Functions ─────────────────────────────────────────

def write_incident_to_iceberg(incident):
    """
    Writes a detected incident to Iceberg and Kafka
    Uses try/except so if Iceberg fails the pipeline keeps running
    """
    print(f"\n INCIDENT DETECTED: {incident['incident_id']}")
    print(f"   Type:     {incident['incident_type']}")
    print(f"   App:      {incident['app_id']}")
    print(f"   Severity: {incident['severity']}")
    print(f"   Cause:    {incident['root_cause']}")

    # Try to write to Iceberg
    try:
        # Get current time without timezone info -- Iceberg requires this
        now = datetime.utcnow().replace(tzinfo=None)

        # Build PyArrow table -- every column must have explicit type
        # No None values allowed in Iceberg v2
        df = pa.table({
            "incident_id":  pa.array([str(incident["incident_id"])],             type=pa.string()),
            "app_id":       pa.array([str(incident["app_id"])],                  type=pa.string()),
            "severity":     pa.array([str(incident["severity"])],                type=pa.string()),
            "blast_radius": pa.array([str(incident.get("blast_radius", "N/A"))], type=pa.string()),
            "root_cause":   pa.array([str(incident["root_cause"])],              type=pa.string()),
            "opened_at":    pa.array([now],                                      type=pa.timestamp("us")),
            "resolved_at":  pa.array([now],                                      type=pa.timestamp("us")),
            "mttr_seconds": pa.array([0],                                        type=pa.int64()),
        })

        # Write to Iceberg incidents table
        incidents_table.append(df)
        print(f"   Written to Iceberg successfully!")

    except Exception as e:
        # If Iceberg write fails just log it and continue
        # The incident still goes to Kafka so MTTRTracker keeps working
        print(f"   Iceberg write error: {e}")
        print(f"   Continuing -- incident still sent to Kafka")

    # Always publish to Kafka incidents topic
    # This is how Flink Job 2 MTTRTracker receives incidents
    incident_producer.send('incidents', value=incident)
    incident_producer.flush()
    print(f"   Published to Kafka incidents topic!")


def check_single_app_failure(app_id, error_rate, app_tier):
    """
    Pattern 1: Single app failure detection
    If error_rate > 5% for 3 consecutive readings --> create incident
    """
    # Add current error rate to history for this app
    error_rate_history[app_id].append(error_rate)

    # Only keep last 3 readings
    if len(error_rate_history[app_id]) > 3:
        error_rate_history[app_id].pop(0)

    # Check if all 3 consecutive readings are above 5%
    history = error_rate_history[app_id]
    if (len(history) == 3 and
        all(rate > 5.0 for rate in history) and
        app_id not in active_incidents):

        # Severity based on app tier
        # TIER1 = P1 (most critical), TIER2 = P2, TIER3 = P3
        if app_tier == "TIER1":
            severity = "P1"
        elif app_tier == "TIER2":
            severity = "P2"
        else:
            severity = "P3"

        incident = {
            "incident_id":   str(uuid.uuid4()),
            "incident_type": "SINGLE_APP_FAILURE",
            "app_id":        app_id,
            "severity":      severity,
            "blast_radius":  app_id,
            "root_cause":    f"error_rate {history[-1]}% exceeded 5% for 3 consecutive windows",
            "opened_at":     datetime.utcnow().isoformat()
        }

        # Mark this app as having an active incident
        active_incidents.add(app_id)
        write_incident_to_iceberg(incident)
        return True

    return False


def check_cascade_failure():
    """
    Pattern 2: Cascade failure detection
    If 3+ apps went DOWN within 5 minutes --> one parent incident
    """
    now = datetime.utcnow()
    five_minutes_ago = now - timedelta(minutes=5)

    # Find all apps that went DOWN in the last 5 minutes
    recent_downs = {
        app_id: down_time
        for app_id, down_time in apps_down_time.items()
        if down_time >= five_minutes_ago
    }

    # If 3 or more apps down together it is a cascade failure
    if len(recent_downs) >= 3:
        affected_apps = list(recent_downs.keys())
        blast_radius  = ", ".join(affected_apps)

        incident = {
            "incident_id":   str(uuid.uuid4()),
            "incident_type": "CASCADE_FAILURE",
            "app_id":        "MULTIPLE",
            "severity":      "P1",
            "blast_radius":  blast_radius,
            "root_cause":    f"{len(affected_apps)} apps degraded simultaneously: {blast_radius}",
            "opened_at":     datetime.utcnow().isoformat()
        }

        # Clear downs so we dont create duplicate cascade incidents
        apps_down_time.clear()
        write_incident_to_iceberg(incident)
        return True

    return False


def check_deployment_regression(app_id, error_rate):
    """
    Pattern 3: Deployment regression detection
    If error rate spikes 3x above baseline within 30 min of deployment
    """
    # No recent deployment for this app -- skip
    if app_id not in recent_deployments:
        return False

    deployment  = recent_deployments[app_id]
    deploy_time = deployment["time"]
    now         = datetime.utcnow()

    # Only check if deployment happened within last 30 minutes
    thirty_minutes_ago = now - timedelta(minutes=30)
    if deploy_time < thirty_minutes_ago:
        # Deployment too old -- remove it from memory
        del recent_deployments[app_id]
        return False

    # Check if error rate spiked more than 3x above baseline
    baseline = baseline_error_rates[app_id]
    if error_rate > (baseline * 3) and app_id not in active_incidents:

        incident = {
            "incident_id":   str(uuid.uuid4()),
            "incident_type": "DEPLOYMENT_REGRESSION",
            "app_id":        app_id,
            "severity":      "P2",
            "blast_radius":  app_id,
            "root_cause":    f"Deployment {deployment['version']} by {deployment['deployer']} caused error spike: {error_rate}% vs baseline {baseline}%",
            "opened_at":     datetime.utcnow().isoformat()
        }

        active_incidents.add(app_id)
        write_incident_to_iceberg(incident)
        return True

    return False


def update_baseline(app_id, error_rate):
    """
    Updates the rolling baseline error rate for each app
    Formula: 90% old baseline + 10% new reading
    This slowly adjusts baseline over time
    """
    current = baseline_error_rates[app_id]
    baseline_error_rates[app_id] = round((current * 0.9) + (error_rate * 0.1), 2)


# ── Main Loop ────────────────────────────────────────────────

print("=" * 55)
print("Flink Job 1: IncidentCorrelator started")
print("Listening for events from Kafka...")
print("Press Ctrl+C to stop")
print("=" * 55)

loop_count = 0

try:
    while True:
        loop_count += 1

        # ── Step 1: Read deployment events from Kafka ───────
        for message in deployment_consumer:
            event    = message.value
            app_id   = event["app_id"]
            version  = event["version"]
            deployer = event["deployer"]

            # Store deployment so we can detect regression later
            recent_deployments[app_id] = {
                "version":  version,
                "deployer": deployer,
                "time":     datetime.utcnow()
            }
            print(f"[DEPLOY TRACKED] {app_id} --> {version} by {deployer}")

        # ── Step 2: Read health events from Kafka ───────────
        for message in health_consumer:
            event      = message.value
            app_id     = event["app_id"]
            error_rate = event["error_rate"]
            status     = event["status"]
            app_tier   = event["app_tier"]

            print(f"[PROCESSING] {app_id} status={status} error_rate={error_rate}%")

            # Update the baseline error rate slowly over time
            update_baseline(app_id, error_rate)

            # If app is DOWN remember when it went down
            # This is used for cascade failure detection
            if status == "DOWN":
                apps_down_time[app_id] = datetime.utcnow()

            # If app recovered clear its active incident flag
            # So next time it fails we create a new incident
            if status == "OK" and app_id in active_incidents:
                active_incidents.discard(app_id)
                print(f"[RECOVERED] {app_id} is back to OK")

            # Run Pattern 1: single app failure check
            check_single_app_failure(app_id, error_rate, app_tier)

            # Run Pattern 3: deployment regression check
            check_deployment_regression(app_id, error_rate)

        # ── Step 3: Check cascade failure ───────────────────
        # Do this after reading all health events
        check_cascade_failure()

        # Print status every 60 loops
        if loop_count % 60 == 0:
            print(f"\n[STATUS] Active incidents: {len(active_incidents)}")
            print(f"[STATUS] Apps being tracked: {len(error_rate_history)}")
            print(f"[STATUS] Recent deployments: {len(recent_deployments)}\n")

        # Wait 1 second before next loop
        time.sleep(1)

except KeyboardInterrupt:
    print(f"\nIncidentCorrelator stopped.")
    print(f"Total active incidents at shutdown: {len(active_incidents)}")
    health_consumer.close()
    deployment_consumer.close()
    incident_producer.close()
