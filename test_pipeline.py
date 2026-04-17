# ============================================================
# PIPELINE TEST CASES
# ============================================================
# Runs all 10 test cases automatically
# Used by Jenkins for CI/CD test execution
# Run with: python test_pipeline.py
# ============================================================
 
import os
import sys
import json
import unittest
from datetime import datetime
 
os.environ["AWS_REGION"] = "us-east-1"
os.environ["AWS_ACCESS_KEY_ID"] = "admin"
os.environ["AWS_SECRET_ACCESS_KEY"] = "admin123"
 
# ── Helper to connect to Iceberg ─────────────────────────────
 
def get_catalog():
    from pyiceberg.catalog.rest import RestCatalog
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
 
def get_table_df(table_name):
    catalog = get_catalog()
    table   = catalog.load_table(f"incident_db.{table_name}")
    return table.scan().to_arrow().to_pandas()
 
# ── Test Cases ───────────────────────────────────────────────
 
class TestKafkaTopics(unittest.TestCase):
    """TC006 - Kafka topics exist and are reachable"""
 
    def test_kafka_topics_exist(self):
        """TC006 - Kafka topics exist"""
        from kafka import KafkaAdminClient
        try:
            admin = KafkaAdminClient(bootstrap_servers='localhost:9092')
            topics = admin.list_topics()
            self.assertIn('app.health.events', topics,
                "app.health.events topic missing")
            self.assertIn('app.errors', topics,
                "app.errors topic missing")
            self.assertIn('app.deployments', topics,
                "app.deployments topic missing")
            self.assertIn('incidents', topics,
                "incidents topic missing")
            admin.close()
            print("PASS TC006 - All 4 Kafka topics exist")
        except Exception as e:
            self.fail(f"Kafka connection failed: {e}")
 
 
class TestIcebergTables(unittest.TestCase):
    """TC007 - Iceberg tables exist and have data"""
 
    def test_incidents_table_exists(self):
        """TC007a - incidents table exists"""
        try:
            df = get_table_df('incidents')
            self.assertIsNotNone(df, "incidents table returned None")
            print(f"PASS TC007a - incidents table exists with {len(df)} rows")
        except Exception as e:
            self.fail(f"incidents table error: {e}")
 
    def test_incidents_table_has_data(self):
        """TC007b - incidents table has data"""
        df = get_table_df('incidents')
        self.assertGreater(len(df), 0,
            "incidents table is empty - Flink Job 1 may not be writing")
        print(f"PASS TC007b - incidents table has {len(df)} rows")
 
    def test_mttr_metrics_table_exists(self):
        """TC007c - mttr_metrics table exists"""
        try:
            df = get_table_df('mttr_metrics')
            self.assertIsNotNone(df)
            print(f"PASS TC007c - mttr_metrics table exists with {len(df)} rows")
        except Exception as e:
            self.fail(f"mttr_metrics table error: {e}")
 
    def test_all_tables_exist(self):
        """TC007d - all 4 Iceberg tables exist"""
        tables = ['incidents', 'incident_timeline',
                  'incident_sla_breaches', 'mttr_metrics']
        for table in tables:
            try:
                df = get_table_df(table)
                self.assertIsNotNone(df)
                print(f"PASS TC007d - {table} exists with {len(df)} rows")
            except Exception as e:
                self.fail(f"Table {table} not found: {e}")
 
 
class TestIncidentDetection(unittest.TestCase):
    """TC001, TC002, TC003 - Incident types in Iceberg"""
 
    def test_incidents_have_required_columns(self):
        """TC001 - incidents table has all required columns"""
        df = get_table_df('incidents')
        required_columns = [
            'incident_id', 'app_id', 'severity',
            'blast_radius', 'root_cause', 'opened_at'
        ]
        for col in required_columns:
            self.assertIn(col, df.columns,
                f"Missing column: {col}")
        print("PASS TC001 - All required columns present in incidents table")
 
    def test_severity_values_are_valid(self):
        """TC001 - severity values are P1 P2 or P3"""
        df = get_table_df('incidents')
        if len(df) > 0:
            valid_severities = ['P1', 'P2', 'P3']
            invalid = df[~df['severity'].isin(valid_severities)]
            self.assertEqual(len(invalid), 0,
                f"Invalid severity values found: {invalid['severity'].unique()}")
            print(f"PASS TC001 - All severity values are valid P1/P2/P3")
 
    def test_cascade_failures_detected(self):
        """TC002 - cascade failures exist in incidents"""
        df = get_table_df('incidents')
        if len(df) > 0:
            cascade = df[df['app_id'] == 'MULTIPLE']
            self.assertGreater(len(cascade), 0,
                "No cascade failures detected - check Flink Job 1")
            print(f"PASS TC002 - {len(cascade)} cascade failures detected")
 
    def test_p1_incidents_exist(self):
        """TC001 - P1 incidents exist"""
        df = get_table_df('incidents')
        if len(df) > 0:
            p1 = df[df['severity'] == 'P1']
            self.assertGreater(len(p1), 0,
                "No P1 incidents found")
            print(f"PASS TC001 - {len(p1)} P1 incidents found")
 
 
class TestMTTRCalculation(unittest.TestCase):
    """TC005 - MTTR calculation is correct"""
 
    def test_mttr_metrics_has_data(self):
        """TC005 - MTTR metrics table has data"""
        df = get_table_df('mttr_metrics')
        self.assertGreater(len(df), 0,
            "mttr_metrics table is empty - Flink Job 2 may not be writing")
        print(f"PASS TC005 - mttr_metrics has {len(df)} rows")
 
    def test_mttr_values_are_positive(self):
        """TC005 - MTTR values are positive numbers"""
        df = get_table_df('mttr_metrics')
        if len(df) > 0:
            negative = df[df['mttr_seconds'] < 0]
            self.assertEqual(len(negative), 0,
                "Negative MTTR values found")
            print(f"PASS TC005 - All MTTR values are positive")
 
    def test_mttr_has_app_id(self):
        """TC005 - MTTR records have app_id"""
        df = get_table_df('mttr_metrics')
        if len(df) > 0:
            missing = df[df['app_id'].isna()]
            self.assertEqual(len(missing), 0,
                "MTTR records with missing app_id found")
            print(f"PASS TC005 - All MTTR records have app_id")
 
 
class TestGrafanaAPI(unittest.TestCase):
    """TC009 - Grafana API is working"""
 
    def test_grafana_api_health(self):
        """TC009 - Grafana API health check"""
        import requests
        try:
            response = requests.get('http://localhost:5000/')
            self.assertEqual(response.status_code, 200,
                "Grafana API not responding")
            print("PASS TC009 - Grafana API is running on port 5000")
        except Exception as e:
            self.fail(f"Grafana API not reachable: {e}")
 
    def test_grafana_api_search(self):
        """TC009 - Grafana API returns metrics list"""
        import requests
        try:
            response = requests.post(
                'http://localhost:5000/search',
                json={},
                headers={'Content-Type': 'application/json'}
            )
            self.assertEqual(response.status_code, 200)
            metrics = response.json()
            self.assertIn('incidents_count', metrics)
            self.assertIn('active_incidents', metrics)
            print(f"PASS TC009 - Grafana API returns {len(metrics)} metrics")
        except Exception as e:
            self.fail(f"Grafana API search failed: {e}")
 
    def test_grafana_api_query_incidents(self):
        """TC009 - Grafana API returns incident data"""
        import requests
        try:
            payload = {
                "targets": [{"target": "incidents_count"}],
                "range":   {"from": "now-6h", "to": "now"}
            }
            response = requests.post(
                'http://localhost:5000/query',
                json=payload,
                headers={'Content-Type': 'application/json'}
            )
            self.assertEqual(response.status_code, 200)
            data = response.json()
            self.assertGreater(len(data), 0,
                "Grafana API returned empty data")
            print(f"PASS TC009 - Grafana API query returning data")
        except Exception as e:
            self.fail(f"Grafana API query failed: {e}")
 
 
class TestIcebergCatalog(unittest.TestCase):
    """TC007 - Iceberg REST catalog is running"""
 
    def test_iceberg_catalog_reachable(self):
        """TC007 - Iceberg catalog responds"""
        import requests
        try:
            response = requests.get('http://localhost:8181/v1/config')
            self.assertEqual(response.status_code, 200,
                "Iceberg catalog not responding")
            print("PASS - Iceberg REST catalog is running on port 8181")
        except Exception as e:
            self.fail(f"Iceberg catalog not reachable: {e}")
 
    def test_iceberg_namespace_exists(self):
        """TC007 - incident_db namespace exists"""
        import requests
        response = requests.get(
            'http://localhost:8181/v1/namespaces'
        )
        data = response.json()
        namespaces = [n[0] for n in data.get('namespaces', [])]
        self.assertIn('incident_db', namespaces,
            "incident_db namespace not found in Iceberg catalog")
        print("PASS - incident_db namespace exists in Iceberg catalog")
 
 
# ── Run all tests and print summary ──────────────────────────
 
if __name__ == '__main__':
    print("=" * 60)
    print("PIPELINE TEST EXECUTION")
    print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 60)
 
    loader = unittest.TestLoader()
    suite  = unittest.TestSuite()
 
    suite.addTests(loader.loadTestsFromTestCase(TestKafkaTopics))
    suite.addTests(loader.loadTestsFromTestCase(TestIcebergTables))
    suite.addTests(loader.loadTestsFromTestCase(TestIncidentDetection))
    suite.addTests(loader.loadTestsFromTestCase(TestMTTRCalculation))
    suite.addTests(loader.loadTestsFromTestCase(TestGrafanaAPI))
    suite.addTests(loader.loadTestsFromTestCase(TestIcebergCatalog))
 
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
 
    print("\n" + "=" * 60)
    print("TEST SUMMARY")
    print("=" * 60)
    print(f"Total tests run:  {result.testsRun}")
    print(f"Passed:           {result.testsRun - len(result.failures) - len(result.errors)}")
    print(f"Failed:           {len(result.failures)}")
    print(f"Errors:           {len(result.errors)}")
    print(f"Finished at:      {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 60)
 
    if result.wasSuccessful():
        print("ALL TESTS PASSED")
        sys.exit(0)
    else:
        print("SOME TESTS FAILED")
        sys.exit(1)
 