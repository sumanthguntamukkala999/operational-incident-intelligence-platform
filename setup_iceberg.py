cat > reset_iceberg.py << 'PYEOF'
import os
os.environ["AWS_REGION"] = "us-east-1"
os.environ["AWS_ACCESS_KEY_ID"] = "admin"
os.environ["AWS_SECRET_ACCESS_KEY"] = "admin123"

from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType, LongType, TimestampType, DoubleType, IntegerType

catalog = RestCatalog(
    name="iceberg",
    uri="http://localhost:8181",
    warehouse="s3://iceberg/",
    **{"s3.endpoint": "http://localhost:9000", "s3.access-key-id": "admin", "s3.secret-access-key": "admin123", "s3.path-style-access": "true", "s3.region": "us-east-1"}
)

try:
    for table in catalog.list_tables("incident_db"):
        catalog.drop_table(table)
        print("Dropped:", table)
except Exception as e:
    print("Drop error:", e)

try:
    catalog.drop_namespace("incident_db")
    print("Dropped namespace")
except Exception as e:
    print("Drop namespace skipped:", e)

catalog.create_namespace("incident_db")
print("Created namespace: incident_db")

catalog.create_table("incident_db.incidents", Schema(NestedField(1,"incident_id",StringType(),required=True),NestedField(2,"app_id",StringType(),required=True),NestedField(3,"severity",StringType(),required=True),NestedField(4,"blast_radius",StringType(),required=False),NestedField(5,"root_cause",StringType(),required=False),NestedField(6,"opened_at",TimestampType(),required=True),NestedField(7,"resolved_at",TimestampType(),required=False),NestedField(8,"mttr_seconds",LongType(),required=False)))
print("Created: incidents")

catalog.create_table("incident_db.incident_timeline", Schema(NestedField(1,"incident_id",StringType(),required=True),NestedField(2,"status",StringType(),required=True),NestedField(3,"changed_at",TimestampType(),required=True),NestedField(4,"changed_by",StringType(),required=False),NestedField(5,"event_type",StringType(),required=False)))
print("Created: incident_timeline")

catalog.create_table("incident_db.incident_sla_breaches", Schema(NestedField(1,"incident_id",StringType(),required=True),NestedField(2,"sla_deadline",TimestampType(),required=True),NestedField(3,"breach_time",TimestampType(),required=True),NestedField(4,"severity",StringType(),required=True),NestedField(5,"escalated_to",StringType(),required=False)))
print("Created: incident_sla_breaches")

catalog.create_table("incident_db.mttr_metrics", Schema(NestedField(1,"app_id",StringType(),required=True),NestedField(2,"mttr_seconds",LongType(),required=True),NestedField(3,"incident_count",IntegerType(),required=True),NestedField(4,"window_date",StringType(),required=True),NestedField(5,"rolling_avg_30d",DoubleType(),required=False)))
print("Created: mttr_metrics")

print("\nVerifying tables:")
for t in catalog.list_tables("incident_db"):
    print(" -", t)
print("\nIceberg setup complete!")
PYEOF