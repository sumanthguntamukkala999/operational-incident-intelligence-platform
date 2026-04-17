# ============================================================
# FLINK JOB 2 — MTTR TRACKER
# ============================================================
# What this file does:
# Reads incidents from Kafka incidents topic
# Does 2 things:
# 1. Tracks SLA timers -- fires alert if not resolved in time
# 2. Calculates MTTR -- how long each incident took to fix
#    Writes results to Iceberg tables
#
# SLA rules:
# P1 incidents must be resolved within 90 minutes
# P2 incidents must be resolved within 4 hours
# P3 incidents must be resolved within 8 hours
# ============================================================
 
import json
import time
import uuid
import os
from datetime import datetime, timedelta
from collections import defaultdict
from kafka import KafkaConsumer, KafkaProducer
 
# Set AWS credentials for Iceberg/MinIO
os.environ["AWS_REGION"] = "us-east-1"
os.environ["AWS_ACCESS_KEY_ID"] = "admin"
os.environ["AWS_SECRET_ACCESS_KEY"] = "admin123"
 
from pyiceberg.catalog.rest import RestCatalog
import pyarrow as pa
 
# ── SLA configuration ────────────────────────────────────────
# How long each severity level has to be resolved
SLA_MINUTES = {
    "P1": 90,    # 90 minutes for critical incidents
    "P2": 240,   # 4 hours for major incidents
    "P3": 480,   # 8 hours for minor incidents
}
 
# ── Connect to Kafka ─────────────────────────────────────────
 
print("Connecting to Kafka...")
 
# Read incidents that Flink Job 1 created
incident_consumer = KafkaConsumer(
    'incidents',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='mttr-tracker',
    consumer_timeout_ms=1000
)
 
# Write SLA breach alerts back to Kafka
sla_producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
 
print("Kafka connected!")
 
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
 
# Load our Iceberg tables
sla_table  = catalog.load_table("incident_db.incident_sla_breaches")
mttr_table = catalog.load_table("incident_db.mttr_metrics")
 
print("Iceberg connected!")
 
# ── In Memory State ──────────────────────────────────────────
# Stores all open incidents with their start time and SLA deadline
# Format: { incident_id: { app_id, severity, opened_at, sla_deadline } }
open_incidents = {}
 
# Stores running MTTR total per app for calculating average
# Format: { app_id: { total_seconds, count } }
mttr_totals = defaultdict(lambda: {"total_seconds": 0, "count": 0})
 
# Track last time we wrote MTTR to Iceberg
last_mttr_write = datetime.utcnow()
 
# ── Helper Functions ─────────────────────────────────────────
 
def register_incident(incident):
    """
    When a new incident arrives start tracking it
    Calculate its SLA deadline based on severity
    """
    incident_id = incident["incident_id"]
    severity    = incident["severity"]
    app_id      = incident["app_id"]
    opened_at   = datetime.utcnow()
 
    # Calculate SLA deadline
    sla_minutes = SLA_MINUTES.get(severity, 240)
    sla_deadline = opened_at + timedelta(minutes=sla_minutes)
 
    # Store in memory
    open_incidents[incident_id] = {
        "app_id":       app_id,
        "severity":     severity,
        "opened_at":    opened_at,
        "sla_deadline": sla_deadline,
    }
 
    print(f"\n[INCIDENT REGISTERED] {incident_id}")
    print(f"   App:          {app_id}")
    print(f"   Severity:     {severity}")
    print(f"   SLA deadline: {sla_deadline.strftime('%H:%M:%S')}")
    print(f"   Time allowed: {sla_minutes} minutes")
 
 
def check_sla_breaches():
    """
    Check all open incidents to see if any have breached their SLA
    If SLA deadline has passed fire a breach alert
    """
    now = datetime.utcnow()
    breached = []
 
    for incident_id, incident in open_incidents.items():
        if now > incident["sla_deadline"]:
            breached.append(incident_id)
 
            print(f"\n SLA BREACH DETECTED!")
            print(f"   Incident:  {incident_id}")
            print(f"   App:       {incident['app_id']}")
            print(f"   Severity:  {incident['severity']}")
            print(f"   Breached at: {now.strftime('%H:%M:%S')}")
 
            # Write breach to Iceberg
            df = pa.table({
                "incident_id":  [incident_id],
                "sla_deadline": pa.array(
                                    [incident["sla_deadline"]],
                                    type=pa.timestamp("us")
                                ),
                "breach_time":  pa.array(
                                    [now],
                                    type=pa.timestamp("us")
                                ),
                "severity":     [incident["severity"]],
                "escalated_to": [f"oncall-{incident['severity'].lower()}@bank.com"],
            })
            sla_table.append(df)
            print(f"   Written to Iceberg: incident_sla_breaches")
 
            # Also send to Kafka for Grafana to pick up
            alert = {
                "incident_id":  incident_id,
                "app_id":       incident["app_id"],
                "severity":     incident["severity"],
                "breach_time":  now.isoformat(),
                "alert_type":   "SLA_BREACH"
            }
            sla_producer.send('ops.sla_breaches', value=alert)
            print(f"   Alert sent to Kafka: ops.sla_breaches")
 
    # Remove breached incidents from open list
    for incident_id in breached:
        del open_incidents[incident_id]
 
 
def resolve_incident(incident_id, app_id):
    """
    Simulate resolving an incident
    Calculate MTTR = resolved_at minus opened_at
    Update running average for this app
    """
    if incident_id not in open_incidents:
        return
 
    incident    = open_incidents[incident_id]
    opened_at   = incident["opened_at"]
    resolved_at = datetime.utcnow()
 
    # Calculate how long it took to fix in seconds
    mttr_seconds = int((resolved_at - opened_at).total_seconds())
 
    print(f"\n[INCIDENT RESOLVED] {incident_id}")
    print(f"   App:          {app_id}")
    print(f"   MTTR:         {mttr_seconds} seconds ({mttr_seconds//60} minutes)")
 
    # Update running totals for this app
    mttr_totals[app_id]["total_seconds"] += mttr_seconds
    mttr_totals[app_id]["count"]         += 1
 
    # Remove from open incidents
    del open_incidents[incident_id]
 
 
def write_mttr_to_iceberg():
    """
    Write current MTTR averages to Iceberg every 60 seconds
    This powers the MTTR chart in Grafana
    """
    if not mttr_totals:
        return
 
    print(f"\n[MTTR WRITE] Writing MTTR metrics to Iceberg...")
 
    app_ids      = []
    mttr_seconds = []
    counts       = []
    window_dates = []
    rolling_avgs = []
 
    for app_id, totals in mttr_totals.items():
        count       = totals["count"]
        total       = totals["total_seconds"]
        avg_seconds = total // count if count > 0 else 0
        avg_minutes = round(avg_seconds / 60, 2)
 
        app_ids.append(app_id)
        mttr_seconds.append(avg_seconds)
        counts.append(count)
        window_dates.append(datetime.utcnow().strftime("%Y-%m-%d"))
        rolling_avgs.append(float(avg_minutes))
 
        print(f"   {app_id}: avg MTTR = {avg_minutes} minutes ({count} incidents)")
 
    # Write to Iceberg mttr_metrics table
    df = pa.table({
        "app_id":          app_ids,
        "mttr_seconds":    mttr_seconds,
        "incident_count":  counts,
        "window_date":     window_dates,
        "rolling_avg_30d": rolling_avgs,
    })
    mttr_table.append(df)
    print(f"   Written to Iceberg: mttr_metrics")
 
 
# ── Main Loop ────────────────────────────────────────────────
 
print("=" * 55)
print("Flink Job 2: MTTRTracker started")
print("Listening for incidents from Kafka...")
print("Press Ctrl+C to stop")
print("=" * 55)
 
loop_count = 0
 
try:
    while True:
        loop_count += 1
 
        # ── Read new incidents from Kafka ───────────────────
        for message in incident_consumer:
            incident = message.value
            register_incident(incident)
 
        # ── Check SLA breaches every loop ───────────────────
        if open_incidents:
            check_sla_breaches()
 
        # ── Simulate resolving old incidents ────────────────
        # In production the ops team would mark incidents resolved
        # Here we auto resolve after 10 minutes for testing
        now = datetime.utcnow()
        to_resolve = []
        for inc_id, inc in open_incidents.items():
            age_minutes = (now - inc["opened_at"]).total_seconds() / 60
            if age_minutes > 10:  # auto resolve after 10 minutes
                to_resolve.append((inc_id, inc["app_id"]))
 
        for inc_id, app_id in to_resolve:
            resolve_incident(inc_id, app_id)
 
        # ── Write MTTR to Iceberg every 60 seconds ──────────
        seconds_since_write = (now - last_mttr_write).total_seconds()
        if seconds_since_write >= 60:
            write_mttr_to_iceberg()
            last_mttr_write = datetime.utcnow()
 
        # Print status every 30 loops
        if loop_count % 30 == 0:
            print(f"\n[STATUS] Open incidents: {len(open_incidents)}")
            print(f"[STATUS] Apps with MTTR data: {len(mttr_totals)}")
 
        # Wait 2 seconds before next check
        time.sleep(2)
 
except KeyboardInterrupt:
    print(f"\nMTTRTracker stopped.")
    print(f"Open incidents at shutdown: {len(open_incidents)}")
    # Write final MTTR data before shutting down
    write_mttr_to_iceberg()
    incident_consumer.close()
    sla_producer.close()
 