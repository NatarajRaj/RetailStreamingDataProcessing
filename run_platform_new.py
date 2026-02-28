import os
import subprocess
import time
import sys
import shutil
from pathlib import Path

def run_command(cmd, wait=True, optional=False):
    """Run a shell command with error handling"""
    print(f"\n🚀 Running: {cmd}")
    try:
        process = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if wait:
            stdout, stderr = process.communicate()
            if process.returncode != 0:
                if optional:
                    print(f"⚠️  Command failed (non-critical): {stderr.decode()}")
                    return False
                else:
                    print(f"❌ Command failed: {stderr.decode()}")
                    return False
            else:
                if stdout:
                    print(stdout.decode())
        return True
    except Exception as e:
        if optional:
            print(f"⚠️  Could not run command (non-critical): {e}")
            return False
        else:
            print(f"❌ Error running command: {e}")
            return False


def check_tool_available(tool_name):
    """Check if a tool is available in PATH"""
    return shutil.which(tool_name) is not None


def start_docker():
    """Start Docker infrastructure"""
    print("\n🔥 Starting Docker Infrastructure...")
    if not check_tool_available("docker"):
        print("⚠️  Docker not found in PATH (optional for standalone mode)")
        return False

    # explicitly specify the compose file so that the command works even when
    # the current working directory is not the project root or docker is
    # configured differently on Windows.
    compose_file = Path("docker/docker-compose.yml")
    if compose_file.exists():
        cmd = f"docker compose -f {compose_file} up -d"
    else:
        # fall back to default behaviour to preserve backward compatibility
        cmd = "docker compose up -d"

    return run_command(cmd, optional=True)


def create_kafka_topics():
    """Create Kafka topics using bash or PowerShell"""
    print("\n📦 Creating Kafka Topics...")
    
    compose_file = Path("docker/docker-compose.yml")
    if check_tool_available("bash"):
        return run_command("bash infrastructure/kafka-topics/create_topics.sh", optional=True)
    elif sys.platform == "win32" and check_tool_available("powershell"):
        # If docker compose is available we can call the script inside the kafka
        # container. This avoids requiring bash on the host.
        if compose_file.exists() and check_tool_available("docker"):
            print("ℹ️  Using docker to create topics via container script")
            return run_command(
                f"docker compose -f {compose_file} exec kafka bash /opt/kafka/create_topics.sh",
                optional=True
            )
        else:
            print("⚠️  Bash not found, skipping Kafka topic creation (use Docker Compose for setup)")
            return False
    else:
        print("⚠️  Cannot create Kafka topics (bash not available on Windows)")
        return False


def register_debezium():
    """Register Debezium connector"""
    print("\n🔄 Registering Debezium Connector...")
    
    compose_file = Path("docker/docker-compose.yml")
    if check_tool_available("bash"):
        return run_command("bash infrastructure/debezium/register_connector.sh", optional=True)
    elif sys.platform == "win32" and check_tool_available("docker") and compose_file.exists():
        # invoke inside the connect container if bash isn't available locally
        print("ℹ️  Using docker to register Debezium connector")
        return run_command(
            f"docker compose -f {compose_file} exec connect bash /scripts/register_connector.sh",
            optional=True
        )
    else:
        print("⚠️  Bash not found, skipping Debezium registration")
        print("ℹ️  For local development, use docker-compose to manage services")
        return False


def start_spark_jobs():
    """Start Spark streaming jobs"""
    print("\n⚡ Starting Spark Streaming Jobs...")
    
    # determine how we will launch jobs: prefer spark-submit, otherwise fall back to
    # launching the module with the active Python interpreter.  this allows the
    # platform to work in environments where Spark is installed as a library but
    # there is no system-wide ``spark-submit`` executable.
    spark_submit = None
    if check_tool_available("spark-submit"):
        spark_submit = "spark-submit"
    else:
        spark_home = os.environ.get("SPARK_HOME")
        if spark_home:
            spark_cmd = Path(spark_home) / "bin" / "spark-submit"
            if spark_cmd.exists():
                print(f"ℹ️  Found spark-submit under SPARK_HOME ({spark_cmd})")
                spark_submit = str(spark_cmd)

    if not spark_submit:
        print("⚠️  spark-submit not found in PATH or SPARK_HOME/bin")
        print("ℹ️  Set SPARK_HOME and add $SPARK_HOME/bin to PATH")
        print("ℹ️  Falling back to Python module invocation for each job.")

    jobs = [
        "streaming_jobs/bronze/bronze_stream.py",
        "streaming_jobs/silver/orders_stream.py",
        "streaming_jobs/silver/products_stream.py",
        "streaming_jobs/silver/inventory_stream.py",
        "streaming_jobs/silver/customer_scd2_stream.py",
        "streaming_jobs/gold/real_time_sales_agg.py",
        "streaming_jobs/gold/revenue_by_store_stream.py",
        "streaming_jobs/gold/inventory_alert_stream.py",
        "streaming_jobs/gold/customer_lifetime_value_stream.py"
    ]

    for job in jobs:
        if not Path(job).exists():
            print(f"⚠️  Job file not found: {job}")
            continue

        if spark_submit:
            run_command(f"{spark_submit} {job}", wait=False, optional=True)
        else:
            # convert path to python module path and invoke via -m
            module = job.replace("/", ".").rstrip(".py")
            run_command(f'"{sys.executable}" -m {module}', wait=False, optional=True)

        time.sleep(2)

    return True


def start_event_generator():
    """Start the event generator by running the generator main script"""
    print("\n📡 Starting Event Generator...")

    python_exe = sys.executable

    # the true entrypoint is ``run_generator.py`` which kicks off an infinite loop
    entry = Path("event_generator/run_generator.py")
    if entry.exists():
        run_command(f'"{python_exe}" {entry}', wait=False, optional=True)
    else:
        print("⚠️  event generator entrypoint not found: run_generator.py")
        print("ℹ️  check that you are in the project root")

    return True


def show_system_info():
    """Display system information and available tools"""
    print("\n📋 System Information:")
    print(f"  OS: {sys.platform}")
    print(f"  Python: {sys.version.split()[0]}")
    print(f"  Python Exe: {sys.executable}")
    print(f"  Working Dir: {os.getcwd()}")
    print()
    print("🔧 Available Tools:")
    
    tools = ["docker", "docker-compose", "spark-submit", "bash", "python", "pip"]
    for tool in tools:
        if check_tool_available(tool):
            print(f"  ✅ {tool}")
        else:
            print(f"  ❌ {tool}")
    print()


def show_menu():
    """Show startup menu"""
    print("\n" + "="*50)
    print(" Retail Streaming Data Processing Platform")
    print("="*50)
    print("\nSelect startup mode:")
    print("  1) Full Stack (Docker + Spark + Event Gen) - Requires all tools")
    print("  2) Standalone Python (No Docker/Spark) - For development")
    print("  3) Skip startup, just show diagnostics")
    print("  4) Exit")
    print()


def main():
    show_system_info()
    
    while True:
        show_menu()
        
        try:
            choice = input("Enter your choice (1-4): ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\n👋 Exiting...")
            sys.exit(0)

        if choice == "1":
            print("\n" + "="*50)
            print(" Starting Full Stack")
            print("="*50)
            
            if start_docker():
                print("\n⏳ Waiting 20 seconds for services to stabilize...")
                time.sleep(20)
                
                create_kafka_topics()
                register_debezium()
            
            start_spark_jobs()
            time.sleep(5)
            start_event_generator()
            
            print("\n✅ Platform Started Successfully!")
            print("Monitor via:")
            print("  - Kafka: localhost:9092")
            print("  - Spark UI: localhost:4040")
            print("  - Grafana: localhost:3000")
            break

        elif choice == "2":
            print("\n" + "="*50)
            print(" Starting Standalone Mode (Python only)")
            print("="*50)
            
            start_event_generator()
            
            print("\n✅ Event Generator Started!")
            print("Run individual streaming jobs with:")
            print(f'  {sys.executable} streaming_jobs/bronze/bronze_stream.py')
            break

        elif choice == "3":
            print("✅ Diagnostics complete. Exiting...")
            break

        elif choice == "4":
            print("👋 Exiting...")
            sys.exit(0)

        else:
            print("❌ Invalid choice. Please try again.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n👋 Platform startup interrupted. Exiting...")
        sys.exit(0)
