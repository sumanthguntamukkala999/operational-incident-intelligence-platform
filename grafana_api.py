# ============================================================
# GRAFANA API — serves Iceberg data to Grafana
# ============================================================
# What this file does:
# Creates a simple Flask API that reads from Iceberg tables
# and serves the data to Grafana via JSON datasource
#
# Endpoints:
# GET  /health          --> health check
# POST /query           --> main data endpoint for Grafana
# POST /search          --> returns available metrics
# POST /annotations     --> returns incident annotations
# ============================================================
 
import os
import json
from flask import Flask, request, jsonify
from flask_cors import CORS
from datetime import datetime
 
# Set AWS credentials for Iceberg
os.environ["AWS_REGION"] = "us-east-1"
os.environ["AWS_ACCESS_KEY_ID"] = "admin"
os.environ["AWS_SECRET_ACCESS_KEY"] = "admin123"
 
from pyiceberg.catalog.rest import RestCatalog
 
app = Flask(__name__)
CORS(app)  # Allow Grafana to connect from different port
 
# ── Connect to Iceberg ───────────────────────────────────────
 
def get_catalog():
    return RestCatalog(
        name="iceberg",
        uri="http://localhost:8181",
        warehouse="s3://iceberg/",
        **{
            "s3.endpoint":          "http://localhost:9000",
            "s3.access-key-id":     "admin",
            "s3.secret-access-key": "admin123",
            "s3.path-style-access": "true",
            "s3.region":            "us-east-1"
        }
    )
 
def read_table(table_name):
    try:
        catalog = get_catalog()
        table   = catalog.load_table(f"incident_db.{table_name}")
        df      = table.scan().to_arrow().to_pandas()
        return df
    except Exception as e:
        print(f"Error reading {table_name}: {e}")
        return None
 
# ── Grafana required endpoints ───────────────────────────────
 
@app.route('/', methods=['GET'])
def health():
    return "OK", 200
 
@app.route('/search', methods=['POST'])
def search():
    # Returns list of available metrics Grafana can query
    return jsonify([
        "incidents_count",
        "incidents_by_severity",
        "incidents_by_type",
        "top_apps_by_incidents",
        "average_mttr",
        "mttr_per_app",
        "sla_breaches",
        "active_incidents",
        "app_health_status"
    ])
 
@app.route('/query', methods=['POST'])
def query():
    req     = request.get_json()
    results = []
 
    for target in req.get('targets', []):
        metric = target.get('target', '')
 
        # ── Metric 1: Total incident count ──────────────────
        if metric == 'incidents_count':
            df = read_table('incidents')
            count = len(df) if df is not None else 0
            results.append({
                "type":    "table",
                "columns": [{"text": "Total Incidents", "type": "number"}],
                "rows":    [[count]]
            })
 
        # ── Metric 2: Incidents by severity ─────────────────
        elif metric == 'incidents_by_severity':
            df = read_table('incidents')
            if df is not None and len(df) > 0:
                severity_counts = df['severity'].value_counts().reset_index()
                severity_counts.columns = ['Severity', 'Count']
                results.append({
                    "type":    "table",
                    "columns": [
                        {"text": "Severity", "type": "string"},
                        {"text": "Count",    "type": "number"}
                    ],
                    "rows": severity_counts.values.tolist()
                })
 
        # ── Metric 3: Incidents by type ─────────────────────
        elif metric == 'incidents_by_type':
            df = read_table('incidents')
            if df is not None and len(df) > 0 and 'incident_type' in df.columns:
                type_counts = df['incident_type'].value_counts().reset_index()
                type_counts.columns = ['Type', 'Count']
                results.append({
                    "type":    "table",
                    "columns": [
                        {"text": "Type",  "type": "string"},
                        {"text": "Count", "type": "number"}
                    ],
                    "rows": type_counts.values.tolist()
                })
 
        # ── Metric 4: Top apps by incidents ─────────────────
        elif metric == 'top_apps_by_incidents':
            df = read_table('incidents')
            if df is not None and len(df) > 0:
                app_counts = df['app_id'].value_counts().head(10).reset_index()
                app_counts.columns = ['App', 'Incidents']
                results.append({
                    "type":    "table",
                    "columns": [
                        {"text": "App",       "type": "string"},
                        {"text": "Incidents", "type": "number"}
                    ],
                    "rows": app_counts.values.tolist()
                })
 
        # ── Metric 5: Average MTTR ───────────────────────────
        elif metric == 'average_mttr':
            df = read_table('mttr_metrics')
            if df is not None and len(df) > 0:
                avg_mttr = df['mttr_seconds'].mean()
                avg_mins = round(avg_mttr / 60, 2)
                results.append({
                    "type":    "table",
                    "columns": [
                        {"text": "Avg MTTR (seconds)", "type": "number"},
                        {"text": "Avg MTTR (minutes)", "type": "number"}
                    ],
                    "rows": [[round(avg_mttr, 0), avg_mins]]
                })
 
        # ── Metric 6: MTTR per app ───────────────────────────
        elif metric == 'mttr_per_app':
            df = read_table('mttr_metrics')
            if df is not None and len(df) > 0:
                results.append({
                    "type":    "table",
                    "columns": [
                        {"text": "App",              "type": "string"},
                        {"text": "MTTR (seconds)",   "type": "number"},
                        {"text": "Incident Count",   "type": "number"},
                        {"text": "Avg MTTR (mins)",  "type": "number"}
                    ],
                    "rows": df[['app_id', 'mttr_seconds', 'incident_count', 'rolling_avg_30d']].values.tolist()
                })
 
        # ── Metric 7: SLA breaches ───────────────────────────
        elif metric == 'sla_breaches':
            df = read_table('incident_sla_breaches')
            count = len(df) if df is not None else 0
            results.append({
                "type":    "table",
                "columns": [{"text": "SLA Breaches", "type": "number"}],
                "rows":    [[count]]
            })
 
        # ── Metric 8: Active incidents ───────────────────────
        elif metric == 'active_incidents':
            df = read_table('incidents')
            if df is not None and len(df) > 0:
                results.append({
                    "type":    "table",
                    "columns": [
                        {"text": "Incident ID", "type": "string"},
                        {"text": "App",         "type": "string"},
                        {"text": "Severity",    "type": "string"},
                        {"text": "Root Cause",  "type": "string"},
                    ],
                    "rows": df[['incident_id', 'app_id', 'severity', 'root_cause']].tail(10).values.tolist()
                })
 
    return jsonify(results)
 
@app.route('/annotations', methods=['POST'])
def annotations():
    # Returns incident annotations for Grafana charts
    df = read_table('incidents')
    annotations = []
    if df is not None and len(df) > 0:
        for _, row in df.tail(20).iterrows():
            annotations.append({
                "annotation": "incident",
                "time":       int(datetime.utcnow().timestamp() * 1000),
                "title":      f"Incident: {row['app_id']}",
                "text":       f"Severity: {row['severity']} | {row['root_cause']}",
                "tags":       [row['severity']]
            })
    return jsonify(annotations)
 
# ── Start the API ────────────────────────────────────────────
 
if __name__ == '__main__':
    print("=" * 55)
    print("Grafana API starting on port 5000")
    print("Grafana can now connect to http://localhost:5000")
    print("=" * 55)
    app.run(host='0.0.0.0', port=5000, debug=False)
 