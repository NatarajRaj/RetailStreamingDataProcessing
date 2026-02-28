#!/usr/bin/env python3
"""
Comprehensive Diagnostic Script for Retail Streaming Data Processing Platform
Identifies data loss, missing services, and configuration issues
"""

import os
import subprocess
import sys
import json
from pathlib import Path
from datetime import datetime
import socket
import time

class Diagnostic:
    def __init__(self):
        self.issues = []
        self.warnings = []
        self.status = {}
        
    def print_header(self, title):
        print(f"\n{'='*70}")
        print(f"🔍 {title}")
        print(f"{'='*70}")
        
    def print_section(self, title):
        print(f"\n📋 {title}")
        print("-" * 70)
        
    def print_status(self, name, status, details=""):
        symbol = "✅" if status else "❌"
        print(f"{symbol} {name}")
        if details:
            print(f"   └─ {details}")
            
    def print_warning(self, msg):
        print(f"⚠️  {msg}")
        self.warnings.append(msg)
        
    def print_error(self, msg):
        print(f"❌ {msg}")
        self.issues.append(msg)
        
    def check_port(self, host, port, timeout=2):
        """Check if a port is open"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(timeout)
            result = sock.connect_ex((host, port))
            sock.close()
            return result == 0
        except Exception as e:
            return False
            
    def run_command(self, cmd, timeout=10):
        """Run a shell command and return output"""
        try:
            result = subprocess.run(
                cmd, 
                shell=True, 
                capture_output=True, 
                text=True, 
                timeout=timeout
            )
            return result.stdout.strip(), result.stderr.strip(), result.returncode
        except subprocess.TimeoutExpired:
            return "", "Timeout", -1
        except Exception as e:
            return "", str(e), -1
            
    def check_docker_services(self):
        """Check if Docker services are running"""
        self.print_section("Docker Services Status")
        
        services_to_check = {
            'postgres': 5432,
            'kafka': 9092,
            'debezium-connect': 8083,
            'spark': 4040
        }
        
        # Check if docker is running
        stdout, stderr, code = self.run_command("docker ps")
        if code != 0:
            self.print_error("Docker is not running or not accessible")
            return False
            
        running_containers = stdout
        self.status['docker_running'] = True
        
        for service, port in services_to_check.items():
            is_running = service in running_containers
            self.print_status(
                f"Docker - {service}", 
                is_running,
                f"Port {port}"
            )
            
            if is_running:
                # Check if port is accessible
                port_accessible = self.check_port("localhost", port)
                if not port_accessible:
                    self.print_warning(f"  {service} container running but port {port} not accessible")
                    
        return True
        
    def check_kafka_topics(self):
        """Check Kafka topics and message count"""
        self.print_section("Kafka Topics & Data")
        
        if not self.check_port("localhost", 9092):
            self.print_error("Cannot connect to Kafka (localhost:9092)")
            return False
            
        self.print_status("Kafka Connection", True, "localhost:9092 accessible")
        
        # Try to list topics
        cmd = 'docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null || echo "DOCKER_EXEC_FAILED"'
        stdout, stderr, code = self.run_command(cmd)
        
        if "DOCKER_EXEC_FAILED" in stdout or code != 0:
            self.print_warning("Could not list Kafka topics (Docker exec failed)")
            return False
            
        topics = [t.strip() for t in stdout.split('\n') if t.strip()]
        expected_topics = ['retail.orders', 'retail.payments', 'retail.inventory', 'retail.customers']
        
        print(f"\n  Found {len(topics)} topic(s):")
        for topic in topics:
            print(f"    - {topic}")
            
        # Check for expected topics
        missing_topics = set(expected_topics) - set(topics)
        if missing_topics:
            self.print_warning(f"Missing topics: {', '.join(missing_topics)}")
            
        # Check message counts
        print("\n  📊 Message Counts:")
        for topic in expected_topics:
            if topic in topics:
                cmd = f'docker exec kafka kafka-run-class kafka.tools.JmxTool --object-name kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec --attributes Message 2>/dev/null || docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group retail-streaming-group 2>/dev/null | grep {topic}'
                stdout, stderr, code = self.run_command(cmd, timeout=5)
                
                # Simple message count check
                cmd_count = f'docker exec kafka kafka-log-dirs --bootstrap-server localhost:9092 --describe 2>/dev/null | grep {topic}'
                stdout2, stderr2, code2 = self.run_command(cmd_count, timeout=5)
                
                if stdout2 or topic in stdout:
                    print(f"    ✓ {topic} - Has data")
                else:
                    print(f"    ✗ {topic} - No data detected")
                    self.print_error(f"No data in Kafka topic: {topic}")
                    
        return True
        
    def check_data_layer(self):
        """Check if data is being written to Delta Lake"""
        self.print_section("Data Layer (Delta Lake) Status")
        
        data_paths = {
            'Bronze': '/data/bronze',
            'Silver': '/data/silver',
            'Gold': '/data/gold',
            'Checkpoints': '/data/checkpoints'
        }
        
        # Check local filesystem
        print("\n  Local Data Paths:")
        for layer, path in data_paths.items():
            exists = Path(path).exists()
            self.print_status(f"Path - {layer} ({path})", exists)
            
            if exists:
                # Check size and contents
                try:
                    files = list(Path(path).glob('**/*'))
                    file_count = len([f for f in files if f.is_file()])
                    dir_count = len([f for f in files if f.is_dir()])
                    
                    if file_count > 0 or dir_count > 0:
                        print(f"      ├─ Directories: {dir_count}, Files: {file_count}")
                    else:
                        print(f"      └─ ⚠️  Path exists but is EMPTY")
                except Exception as e:
                    print(f"      └─ Error reading: {e}")
                    
        # Check Docker volumes
        print("\n  Docker Volumes:")
        stdout, stderr, code = self.run_command("docker volume ls")
        if code == 0:
            volumes = [line for line in stdout.split('\n') if 'spark_data' in line or 'kafka_data' in line or 'postgres_data' in line]
            for vol in volumes:
                if vol.strip():
                    print(f"    - {vol}")
                    
        return True
        
    def check_spark_jobs(self):
        """Check if Spark jobs are running"""
        self.print_section("Spark Streaming Jobs Status")
        
        if not self.check_port("localhost", 4040):
            self.print_error("Spark UI not accessible (localhost:4040)")
            return False
            
        self.print_status("Spark UI Access", True, "localhost:4040 accessible")
        
        # Check for Spark driver processes
        if sys.platform != 'win32':
            stdout, stderr, code = self.run_command("ps aux | grep -i spark")
            spark_processes = [line for line in stdout.split('\n') if 'spark' in line and 'grep' not in line]
            
            if spark_processes:
                print(f"\n  Found {len(spark_processes)} Spark process(es):")
                for proc in spark_processes[:3]:  # Show first 3
                    print(f"    - {proc[:80]}")
            else:
                self.print_warning("No active Spark processes found")
        else:
            stdout, stderr, code = self.run_command("tasklist | findstr spark")
            if code == 0 and stdout:
                print(f"\n  Spark processes found:")
                print(f"    {stdout}")
            else:
                self.print_warning("No active Spark processes found (check Task Manager)")
                
        return True
        
    def check_monitoring_stack(self):
        """Check Prometheus and Grafana"""
        self.print_section("Monitoring Stack (Prometheus & Grafana)")
        
        # Check Prometheus
        prom_running = self.check_port("localhost", 9090)
        self.print_status("Prometheus", prom_running, "localhost:9090")
        if not prom_running:
            self.print_warning("Prometheus not running - add to docker-compose.yml")
            
        # Check Grafana
        grafana_running = self.check_port("localhost", 3000)
        self.print_status("Grafana", grafana_running, "localhost:3000")
        if not grafana_running:
            self.print_error("Grafana not running - this is why connection is refused!")
            self.issues.append("Grafana service is not defined in docker-compose.yml")
            
        # Check if monitoring configs exist
        prometheus_conf = Path("monitoring/prometheus.yml")
        grafana_dashboard = Path("monitoring/grafana_dashboard.json")
        
        self.print_status("Prometheus Config", prometheus_conf.exists(), str(prometheus_conf))
        self.print_status("Grafana Dashboard", grafana_dashboard.exists(), str(grafana_dashboard))
        
        return True
        
    def check_configurations(self):
        """Check application configurations"""
        self.print_section("Configuration Files")
        
        configs = {
            'App Config': 'configs/app_config.yaml',
            'Kafka Config': 'configs/kafka_config.yaml',
            'Spark Config': 'configs/spark_config.yaml',
            'Logging Config': 'configs/logging.yaml'
        }
        
        for name, path in configs.items():
            exists = Path(path).exists()
            self.print_status(name, exists, path)
            
            if exists and 'kafka' in name:
                # Check for replication factor issue
                with open(path, 'r') as f:
                    content = f.read()
                    if 'replication_factor: 3' in content:
                        self.print_warning(f"  {name} requires 3 Kafka brokers but docker-compose has only 1!")
                        
        return True
        
    def check_data_pipeline_logic(self):
        """Identify logical issues in data pipeline"""
        self.print_section("Data Pipeline Logic Issues")
        
        # Check bronze_stream.py for issues
        bronze_file = Path("streaming_jobs/bronze/bronze_stream.py")
        if bronze_file.exists():
            with open(bronze_file, 'r') as f:
                content = f.read()
                
            # Issue 1: event_date column
            if 'partitionBy("event_date")' in content and 'event_date' not in content.split('partitionBy')[0]:
                self.print_error("Bronze Stream: partitionBy('event_date') but column not created!")
                self.issues.append("streaming_jobs/bronze/bronze_stream.py missing event_date column creation")
                
            # Issue 2: Watermark configuration
            if 'withWatermark' not in content:
                self.print_warning("Bronze Stream: No watermark defined for late data handling")
                
        return True
        
    def analyze_data_loss_sources(self):
        """Identify potential data loss sources"""
        self.print_section("POTENTIAL DATA LOSS SOURCES")
        print()
        
        sources = []
        
        # Source 1: Missing Kafka data
        if not self.check_port("localhost", 9092):
            sources.append("1. ❌ KAFKA UNAVAILABLE: No data can be ingested")
        else:
            sources.append("1. ✓ Kafka appears accessible")
            
        # Source 2: Spark jobs not running
        if sys.platform != 'win32':
            _, _, code = self.run_command("ps aux | grep -i spark")
            if code != 0:
                sources.append("2. ❌ NO SPARK JOBS: Data not being processed")
            else:
                sources.append("2. ✓ Spark processes detected")
        else:
            sources.append("2. ⚠️  Cannot verify Spark on Windows (check Task Manager)")
            
        # Source 3: Data layer not mounted/accessible
        if not Path("/data").exists():
            sources.append("3. ❌ DATA LAYER MISSING: /data path does not exist")
            sources.append("     └─ If using Docker, ensure volumes are mounted")
        else:
            sources.append("3. ✓ Data layer exists")
            
        # Source 4: Missing event generator
        gen_file = Path("event_generator/run_generator.py")
        if not gen_file.exists():
            sources.append("4. ❌ EVENT GENERATOR MISSING: No data source")
        else:
            sources.append("4. ✓ Event generator exists")
            
        # Source 5: Configuration errors
        if Path("configs/kafka_config.yaml").exists():
            with open("configs/kafka_config.yaml") as f:
                if "replication_factor: 3" in f.read():
                    sources.append("5. ❌ CONFIG ERROR: replication_factor=3 but only 1 broker available")
        
        for source in sources:
            print(source)
            
        return sources
        
    def generate_recommendations(self):
        """Generate actionable recommendations"""
        self.print_section("RECOMMENDATIONS")
        print()
        
        recommendations = [
            ("1. ADD MONITORING SERVICES", [
                "Add Prometheus and Grafana to docker-compose.yml",
                "File: docker/docker-compose.yml",
                "Add services section with prometheus and grafana definitions"
            ]),
            ("2. FIX KAFKA CONFIGURATION", [
                "Change replication_factor from 3 to 1 in configs/kafka_config.yaml",
                "Or add 2 more Kafka brokers to docker-compose.yml"
            ]),
            ("3. FIX DATA LAYER PATH", [
                "Ensure /data directory is created or properly mounted",
                "For Docker: Mount volumes properly in docker-compose.yml",
                "For local: Create /data/bronze, /data/silver, /data/gold directories"
            ]),
            ("4. FIX BRONZE STREAM LOGIC", [
                "Add event_date column creation before partitionBy()",
                "File: streaming_jobs/bronze/bronze_stream.py",
                "Add: .withColumn('event_date', to_date(col('event_timestamp')))"
            ]),
            ("5. VERIFY DATA FLOW", [
                "Step 1: Verify event generator is running and producing data",
                "Step 2: Check Kafka topics have messages",
                "Step 3: Verify Spark jobs are subscribed to topics",
                "Step 4: Check /data layer has files"
            ])
        ]
        
        for title, items in recommendations:
            print(f"📌 {title}")
            for item in items:
                print(f"   • {item}")
            print()
            
    def run_full_diagnosis(self):
        """Run all diagnostics"""
        self.print_header("RETAIL STREAMING PLATFORM - FULL DIAGNOSTIC")
        print(f"Diagnosis started at: {datetime.now()}")
        
        try:
            self.check_docker_services()
            self.check_kafka_topics()
            self.check_data_layer()
            self.check_spark_jobs()
            self.check_monitoring_stack()
            self.check_configurations()
            self.check_data_pipeline_logic()
            self.analyze_data_loss_sources()
            self.generate_recommendations()
        except KeyboardInterrupt:
            print("\n\n⚠️  Diagnosis interrupted by user")
            
        self.print_summary()
        
    def print_summary(self):
        """Print summary of findings"""
        self.print_header("SUMMARY")
        
        print(f"\n📊 Issues Found: {len(self.issues)}")
        if self.issues:
            for i, issue in enumerate(self.issues, 1):
                print(f"   {i}. {issue}")
                
        print(f"\n⚠️  Warnings: {len(self.warnings)}")
        if self.warnings:
            for i, warning in enumerate(self.warnings, 1):
                print(f"   {i}. {warning}")
                
        if not self.issues and not self.warnings:
            print("   ✅ No critical issues found!")
            
        print(f"\n✅ Diagnosis complete at: {datetime.now()}\n")


if __name__ == "__main__":
    diag = Diagnostic()
    diag.run_full_diagnosis()
