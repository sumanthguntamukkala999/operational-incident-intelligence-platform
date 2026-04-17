# ============================================================
# FAKER DATA PRODUCER
# ============================================================
# What this file does:
# Simulates 50 banking applications sending real-time events
# to Kafka. This gives our Flink jobs data to process.
#
# It sends 3 types of events:
# 1. Health events  --> app.health.events topic
# 2. Error events   --> app.errors topic
# 3. Deployment events --> app.deployments topic
# ============================================================
 
import json
import time
import random
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer
 
# ── Setup ────────────────────────────────────────────────────
 
# Faker generates realistic fake data like names, versions etc
fake = Faker()
 
# Connect to Kafka running on localhost port 9092
# json.dumps converts Python dict to JSON string for Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
 
print("Connected to Kafka successfully!")
 
# ── Define 50 Banking Apps ───────────────────────────────────
 
# These are our 50 simulated banking applications
# Each app has a name, tier (importance), and team
BANKING_APPS = [
    # TIER 1 - Most critical apps (payments, core banking)
    {"app_id": "payment-gateway",     "tier": "TIER1", "team": "payments"},
    {"app_id": "core-banking",        "tier": "TIER1", "team": "core"},
    {"app_id": "fraud-detection",     "tier": "TIER1", "team": "risk"},
    {"app_id": "auth-service",        "tier": "TIER1", "team": "security"},
    {"app_id": "transaction-engine",  "tier": "TIER1", "team": "payments"},
    {"app_id": "account-service",     "tier": "TIER1", "team": "core"},
    {"app_id": "card-processing",     "tier": "TIER1", "team": "payments"},
    {"app_id": "swift-gateway",       "tier": "TIER1", "team": "payments"},
    {"app_id": "balance-service",     "tier": "TIER1", "team": "core"},
    {"app_id": "kyc-service",         "tier": "TIER1", "team": "compliance"},
 
    # TIER 2 - Important but not most critical
    {"app_id": "loan-service",        "tier": "TIER2", "team": "lending"},
    {"app_id": "mortgage-service",    "tier": "TIER2", "team": "lending"},
    {"app_id": "notification-service","tier": "TIER2", "team": "comms"},
    {"app_id": "report-service",      "tier": "TIER2", "team": "analytics"},
    {"app_id": "audit-service",       "tier": "TIER2", "team": "compliance"},
    {"app_id": "interest-engine",     "tier": "TIER2", "team": "core"},
    {"app_id": "limit-service",       "tier": "TIER2", "team": "risk"},
    {"app_id": "statement-service",   "tier": "TIER2", "team": "core"},
    {"app_id": "forex-service",       "tier": "TIER2", "team": "trading"},
    {"app_id": "tax-service",         "tier": "TIER2", "team": "compliance"},
    {"app_id": "credit-score",        "tier": "TIER2", "team": "risk"},
    {"app_id": "onboarding-service",  "tier": "TIER2", "team": "customer"},
    {"app_id": "document-service",    "tier": "TIER2", "team": "customer"},
    {"app_id": "search-service",      "tier": "TIER2", "team": "platform"},
    {"app_id": "cache-service",       "tier": "TIER2", "team": "platform"},
 
    # TIER 3 - Less critical apps
    {"app_id": "email-service",       "tier": "TIER3", "team": "comms"},
    {"app_id": "sms-service",         "tier": "TIER3", "team": "comms"},
    {"app_id": "chatbot-service",     "tier": "TIER3", "team": "customer"},
    {"app_id": "feedback-service",    "tier": "TIER3", "team": "customer"},
    {"app_id": "analytics-service",   "tier": "TIER3", "team": "analytics"},
    {"app_id": "dashboard-service",   "tier": "TIER3", "team": "analytics"},
    {"app_id": "scheduler-service",   "tier": "TIER3", "team": "platform"},
    {"app_id": "config-service",      "tier": "TIER3", "team": "platform"},
    {"app_id": "log-aggregator",      "tier": "TIER3", "team": "platform"},
    {"app_id": "backup-service",      "tier": "TIER3", "team": "infra"},
    {"app_id": "archival-service",    "tier": "TIER3", "team": "infra"},
    {"app_id": "batch-processor",     "tier": "TIER3", "team": "core"},
    {"app_id": "data-sync",           "tier": "TIER3", "team": "infra"},
    {"app_id": "health-monitor",      "tier": "TIER3", "team": "infra"},
    {"app_id": "file-service",        "tier": "TIER3", "team": "platform"},
    {"app_id": "image-service",       "tier": "TIER3", "team": "platform"},
    {"app_id": "pdf-service",         "tier": "TIER3", "team": "platform"},
    {"app_id": "template-service",    "tier": "TIER3", "team": "platform"},
    {"app_id": "workflow-engine",     "tier": "TIER3", "team": "platform"},
    {"app_id": "rule-engine",         "tier": "TIER3", "team": "risk"},
    {"app_id": "consent-service",     "tier": "TIER3", "team": "compliance"},
    {"app_id": "gdpr-service",        "tier": "TIER3", "team": "compliance"},
    {"app_id": "rate-limiter",        "tier": "TIER3", "team": "platform"},
    {"app_id": "api-gateway",         "tier": "TIER3", "team": "platform"},
    {"app_id": "identity-service",    "tier": "TIER3", "team": "security"},
]
 
# ── Helper Functions ─────────────────────────────────────────
 
def get_app_status(error_rate):
    """
    Decide app status based on its error rate
    - error_rate below 2%  --> app is OK
    - error_rate 2% to 5%  --> app is DEGRADED (slow or partially broken)
    - error_rate above 5%  --> app is DOWN (critical problem)
    """
    if error_rate < 2.0:
        return "OK"
    elif error_rate < 5.0:
        return "DEGRADED"
    else:
        return "DOWN"
 
 
def send_health_event(app):
    """
    Sends a health event for one app to Kafka topic: app.health.events
    This tells Flink Job 1 how the app is doing right now
    """
    # Generate a random error rate between 0% and 8%
    # Most of the time apps are healthy (low error rate)
    error_rate = round(random.uniform(0, 8), 2)
 
    # Build the health event message
    event = {
        "app_id":     app["app_id"],           # which app
        "app_tier":   app["tier"],              # TIER1, TIER2, TIER3
        "team":       app["team"],              # which team owns it
        "status":     get_app_status(error_rate), # OK, DEGRADED, DOWN
        "error_rate": error_rate,              # percentage of errors
        "timestamp":  datetime.utcnow().isoformat()  # when this happened
    }
 
    # Send to Kafka topic
    producer.send('app.health.events', value=event)
    print(f"[HEALTH] {app['app_id']} --> {event['status']} (error_rate: {error_rate}%)")
 
 
def send_error_event(app):
    """
    Sends an error event for one app to Kafka topic: app.errors
    This tells Flink how many errors the app is generating
    """
    # List of common banking app error codes
    error_codes = [
        "DB_TIMEOUT",        # database took too long
        "CONNECTION_REFUSED", # could not connect to another service
        "NULL_POINTER",      # code bug
        "MEMORY_OVERFLOW",   # app running out of memory
        "RATE_LIMIT_HIT",    # too many requests
        "AUTH_FAILED",       # authentication problem
        "PAYMENT_DECLINED",  # payment processing failed
    ]
 
    event = {
        "app_id":     app["app_id"],
        "error_code": random.choice(error_codes),  # pick a random error
        "error_count": random.randint(1, 50),      # how many errors
        "window_start": datetime.utcnow().isoformat(),
        "window_end":   datetime.utcnow().isoformat()
    }
 
    producer.send('app.errors', value=event)
    print(f"[ERROR]  {app['app_id']} --> {event['error_code']} x{event['error_count']}")
 
 
def send_deployment_event(app):
    """
    Sends a deployment event to Kafka topic: app.deployments
    This tells Flink that a new version of this app was deployed
    Flink Job 1 uses this to detect deployment regressions
    """
    # Generate a fake version number like v2.4.1
    version = f"v{random.randint(1,5)}.{random.randint(0,9)}.{random.randint(0,9)}"
 
    event = {
        "app_id":           app["app_id"],
        "version":          version,
        "deployer":         fake.name(),         # fake person who deployed
        "deploy_timestamp": datetime.utcnow().isoformat(),
        "environment":      "production"
    }
 
    producer.send('app.deployments', value=event)
    print(f"[DEPLOY] {app['app_id']} --> {version} deployed by {event['deployer']}")
 
 
# ── Main Loop ────────────────────────────────────────────────
 
print("=" * 55)
print("Starting Faker Producer for 50 Banking Apps")
print("Sending events to Kafka every 2 seconds")
print("Press Ctrl+C to stop")
print("=" * 55)
 
# Counter to track how many events we have sent
event_count = 0
 
try:
    while True:
        # Pick a random app from our 50 apps
        app = random.choice(BANKING_APPS)
 
        # Always send a health event
        send_health_event(app)
 
        # 70% chance of also sending an error event
        if random.random() < 0.7:
            send_error_event(app)
 
        # 10% chance of sending a deployment event
        # Deployments are rare compared to health/error events
        if random.random() < 0.1:
            send_deployment_event(app)
 
        # Make sure events are actually sent to Kafka
        producer.flush()
 
        # Count total events sent
        event_count += 1
 
        # Print a summary every 10 events
        if event_count % 10 == 0:
            print(f"\n Total events sent so far: {event_count}\n")
 
        # Wait 2 seconds before sending next batch of events
        time.sleep(2)
 
except KeyboardInterrupt:
    # User pressed Ctrl+C to stop
    print(f"\nProducer stopped. Total events sent: {event_count}")
    producer.close()