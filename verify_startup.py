#!/usr/bin/env python3
"""
Enhanced Startup Verification Script
Checks if the platform is working correctly and data is flowing
"""

import os
import subprocess
import sys
import json
import time
from pathlib import Path
from datetime import datetime
import socket
import threading

class StartupVerifier:
    def __init__(self):
        self.results = {}
        self.data_checks = {}
        
    def print_header(self, title):
        print(f"\n{'='*80}")
        print(f"  {title}")
        print(f"{'='*80}\n")
        
    def print_step(self, num, title):
        print(f"\n[STEP {num}] {title}")
        print("-" * 80)
        
    def check_port(self, host, port, timeout=2):
        """Check if a port is accessible"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(timeout)
            result = sock.connect_ex((host, port))
            sock.close()
            return result == 0
        except:
            return False
            
    def run_cmd(self, cmd, timeout=10):
        """Run command and return output"""
        try:
            result = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
            return result.stdout.strip(), result.returncode
        except:
            return "", -1
            
    def verify_services(self):
        """Verify all Docker services are running"""
        self.print_step(1, "VERIFY DOCKER SERVICES")
        
        services = {
            'postgres': 5432,
            'kafka': 9092,
            'spark': 4040,
            'prometheus': 9090,
            'grafana': 3000,
            'debezium-connect': 8083
        }
        
        all_running = True
        for service, port in services.items():
            is_running = self.check_port("localhost", port, timeout=1)
            status = "✅ RUNNING" if is_running else "❌ STOPPED"
            print(f"  {service:20} {status:20} (Port {port})")
            self.results[service] = is_running
            if not is_running:
                all_running = False
                
        return all_running
        
    def check_kafka_data(self):
        """Check if Kafka has data"""
        self.print_step(2, "CHECK KAFKA DATA FLOW")
        
        if not self.results.get('kafka'):
            print("  ⚠️  Kafka is not running, skipping data check")
            return False
            
        print("  Attempting to check Kafka topics...")
        
        topics = ['retail.orders', 'retail.payments', 'retail.inventory', 'retail.customers']
        
        # Try to check topic contents
        for topic in topics:
            cmd = f'docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group retail-streaming-group 2>/dev/null | grep {topic}'
            output, code = self.run_cmd(cmd, timeout=5)
            
            if output:
                print(f"  ✅ {topic}: Data detected")
                self.data_checks[topic] = True
            else:
                print(f"  ⏳ {topic}: No data yet (generating...)")
                self.data_checks[topic] = False
                
        return any(self.data_checks.values())
        
    def check_data_files(self):
        """Check if data is being written to storage"""
        self.print_step(3, "CHECK DATA LAYER FILES")
        
        paths = {
            'Bronze': Path('/data/bronze'),
            'Silver': Path('/data/silver'),
            'Gold': Path('/data/gold'),
            'Checkpoints': Path('/data/checkpoints')
        }
        
        has_data = False
        for layer, path in paths.items():
            if path.exists():
                try:
                    files = list(path.glob('**/*'))
                    file_count = len([f for f in files if f.is_file()])
                    
                    if file_count > 0:
                        print(f"  ✅ {layer:20} CONTAINS DATA ({file_count} files)")
                        has_data = True
                    else:
                        print(f"  ⏳ {layer:20} Empty (waiting for writes)")
                except:
                    print(f"  ⚠️  {layer:20} Cannot read")
            else:
                print(f"  ❌ {layer:20} DOES NOT EXIST")
                
        return has_data
        
    def check_spark_jobs(self):
        """Check if Spark jobs are running"""
        self.print_step(4, "CHECK SPARK STREAMING JOBS")
        
        if not self.results.get('spark'):
            print("  ⚠️  Spark is not running")
            return False
            
        print("  Spark UI is accessible")
        print("  Expected running jobs:")
        
        jobs = [
            'RetailBronzeStream',
            'OrdersSilverStream',
            'ProductsSilverStream',
            'InventorySilverStream',
            'CustomerSCD2Stream',
            'RealTimeSalesAgg',
            'RevenueByStoreStream',
            'InventoryAlertStream',
            'CLVStream'
        ]
        
        # On Windows we can't easily check processes, so just list expected
        for i, job in enumerate(jobs, 1):
            print(f"    {i}. {job}")
            
        print("\n  ℹ️  Check Spark UI (localhost:4040) to see active jobs")
        return True
        
    def check_monitoring(self):
        """Check monitoring stack"""
        self.print_step(5, "CHECK MONITORING STACK")
        
        prometheus_ok = self.results.get('prometheus', False)
        grafana_ok = self.results.get('grafana', False)
        
        print(f"  Prometheus: {'✅ READY' if prometheus_ok else '❌ UNAVAILABLE'} (localhost:9090)")
        print(f"  Grafana:    {'✅ READY' if grafana_ok else '❌ UNAVAILABLE'} (localhost:3000)")
        
        if grafana_ok:
            print("\n  ℹ️  Access Grafana:")
            print("      URL: http://localhost:3000")
            print("      User: admin")
            print("      Password: admin (change on first login)")
        
        return prometheus_ok and grafana_ok
        
    def troubleshooting_guide(self):
        """Show troubleshooting guide based on findings"""
        self.print_step(6, "TROUBLESHOOTING GUIDE")
        
        issues = []
        
        if not self.results.get('docker_running'):
            issues.append(("❌ Docker Not Accessible", [
                "Make sure Docker Desktop is running",
                "Check docker connection: docker ps"
            ]))
            
        if not self.results.get('postgres'):
            issues.append(("❌ PostgreSQL Not Running", [
                "Check docker logs: docker logs postgres",
                "Rebuild container: docker compose down && docker compose up -d"
            ]))
            
        if not self.results.get('kafka'):
            issues.append(("❌ Kafka Not Running", [
                "Check logs: docker logs kafka",
                "Ensure topic-init.sh executed successfully"
            ]))
            
        if not self.results.get('spark'):
            issues.append(("❌ Spark Not Running", [
                "Check docker logs: docker logs spark",
                "Spark should be running inside container"
            ]))
            
        if not self.results.get('prometheus'):
            issues.append(("❌ Prometheus Not Running", [
                "Check configs/app_config.yaml",
                "Rebuild docker: docker compose down && docker compose up -d"
            ]))
            
        if not self.results.get('grafana'):
            issues.append(("❌ Grafana Not Running (This is why localhost:3000 refused!)", [
                "Added to docker-compose.yml - rebuild",
                "docker compose down && docker compose up -d",
                "Then access localhost:3000"
            ]))
            
        if not any(self.data_checks.values()):
            issues.append(("❌ No Kafka Data Detected", [
                "Verify event generator is running",
                "Check: streaming_jobs/event_generator/run_generator.py",
                "Watch Kafka: docker logs kafka | grep -i error"
            ]))
            
        if issues:
            print()
            for issue_title, solutions in issues:
                print(f"\n{issue_title}")
                print("  Solutions:")
                for i, solution in enumerate(solutions, 1):
                    print(f"    {i}. {solution}")
        else:
            print("\n✅ All systems nominal! Platform is healthy.\n")
            
    def data_flow_diagram(self):
        """Show data flow diagram"""
        self.print_step(7, "DATA FLOW ARCHITECTURE")
        
        print("""
╔════════════════════════════════════════════════════════════════════════════╗
║                     RETAIL STREAMING DATA PIPELINE                         ║
╚════════════════════════════════════════════════════════════════════════════╝

[EVENT GENERATOR] ─→ [KAFKA TOPICS] ─→ [SPARK STREAMING] ─→ [DELTA LAKE]
       ↓                    ↓                    ↓                  ↓
    (Create events)    (Distribute)        (Transform)        (Store/Analyze)
    
    
  BRONZE LAYER (Raw):      /data/bronze/
    ├─ orders
    ├─ payments
    ├─ inventory
    └─ customers
    
  SILVER LAYER (Cleaned):  /data/silver/
    ├─ orders (deduplicated)
    ├─ products (enriched)
    ├─ inventory (validated)
    └─ customers (SCD2)
    
  GOLD LAYER (Business):   /data/gold/
    ├─ real_time_sales_agg
    ├─ revenue_by_store
    ├─ inventory_alerts
    └─ customer_lifetime_value
    
  MONITORING:              localhost:3000 (Grafana)
    ↓
    Prometheus (localhost:9090) collects metrics
    Grafana visualizes data quality, lag, throughput
        """)
        
    def quick_commands(self):
        """Show useful commands"""
        self.print_step(8, "QUICK REFERENCE COMMANDS")
        
        print("""
  DOCKER OPERATIONS:
    docker compose down           - Stop all services
    docker compose up -d          - Start all services (rebuild if needed)
    docker logs kafka             - View Kafka logs
    docker logs spark             - View Spark logs
    docker ps                     - List running containers
    
  KAFKA OPERATIONS:
    docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
      └─ List all topics
      
    docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list
      └─ List consumer groups
      
  SPARK OPERATIONS:
    http://localhost:4040         - Access Spark UI
    Check "Running Applications" to see active streaming jobs
    
  GRAFANA/MONITORING:
    http://localhost:3000         - Access Grafana
    User: admin | Password: admin
    
  CHECK DATA:
    ls /data/bronze/              - List bronze layer files
    ls /data/silver/              - List silver layer files
    ls /data/gold/                - List gold layer files
        """)
        
    def run_full_check(self):
        """Run complete verification"""
        self.print_header("🚀 RETAIL PLATFORM - STARTUP VERIFICATION")
        print(f"Timestamp: {datetime.now()}\n")
        
        # Quick docker check first
        stdout, code = self.run_cmd("docker ps")
        if code != 0:
            print("❌ ERROR: Docker is not running or not accessible")
            print("Please start Docker Desktop and try again.\n")
            return False
            
        self.results['docker_running'] = True
        print("✅ Docker is accessible\n")
        
        try:
            self.verify_services()
            self.check_kafka_data()
            self.check_data_files()
            self.check_spark_jobs()
            self.check_monitoring()
            self.troubleshooting_guide()
            self.data_flow_diagram()
            self.quick_commands()
            
            # Final status
            self.print_header("FINAL STATUS")
            
            if all(self.results.values()):
                print("✅ ALL SERVICES RUNNING - Platform is healthy!\n")
            else:
                failed = [s for s, v in self.results.items() if not v]
                print(f"⚠️  Some services not running: {', '.join(failed)}\n")
                print("Run: docker compose up -d")
                print("Then wait 30 seconds and rerun this verification\n")
                
        except KeyboardInterrupt:
            print("\n\n👋 Verification cancelled by user")
            
        print(f"Timestamp: {datetime.now()}\n")


if __name__ == "__main__":
    verifier = StartupVerifier()
    verifier.run_full_check()
