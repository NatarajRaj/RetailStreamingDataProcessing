import os
import shutil
import subprocess
import sys
import time
import json
from pathlib import Path

if sys.platform == "win32":
    # Avoid UnicodeEncodeError on default Windows cp1252 terminals.
    for _stream in (sys.stdout, sys.stderr):
        try:
            _stream.reconfigure(encoding="utf-8")
        except Exception:
            pass


def run_command(cmd, wait=True, optional=False):
    """Run a shell command with error handling."""
    print(f"\nRunning: {cmd}")
    try:
        process = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if wait:
            stdout, stderr = process.communicate()
            if process.returncode != 0:
                if optional:
                    print(f"Warning: Command failed (non-critical): {stderr.decode(errors='replace')}")
                    return False
                print(f"Error: Command failed: {stderr.decode(errors='replace')}")
                return False
            if stdout:
                print(stdout.decode(errors="replace"))
        return True
    except Exception as exc:
        if optional:
            print(f"Warning: Could not run command (non-critical): {exc}")
            return False
        print(f"Error: Could not run command: {exc}")
        return False


def check_tool_available(tool_name):
    """Check if a tool is available in PATH."""
    return shutil.which(tool_name) is not None


def run_capture(cmd):
    """Run command and capture output."""
    try:
        completed = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        return completed.returncode == 0, completed.stdout.strip(), completed.stderr.strip()
    except Exception as exc:
        return False, "", str(exc)


def is_container_running(container_name):
    """Check whether a Docker container is currently running."""
    ok, stdout, _ = run_capture(
        f'docker ps --filter "name=^{container_name}$" --format "{{{{.Names}}}}"'
    )
    if not ok:
        return False
    return any(line.strip() == container_name for line in stdout.splitlines())


def container_status(container_name):
    """Get Docker container status from docker ps -a."""
    ok, stdout, _ = run_capture(
        f'docker ps -a --filter "name=^{container_name}$" --format "{{{{.Status}}}}"'
    )
    if not ok:
        return "unknown"
    return stdout.splitlines()[0].strip() if stdout else "not found"


def verify_required_containers(container_names):
    """Verify required containers are running and print diagnostics."""
    missing_or_down = []
    for name in container_names:
        if not is_container_running(name):
            missing_or_down.append((name, container_status(name)))

    if not missing_or_down:
        return True

    print("\nError: Required containers are not healthy:")
    for name, status in missing_or_down:
        print(f"  - {name}: {status}")
    return False


def get_connector_name(connector_file):
    """Read connector name from Debezium connector JSON."""
    try:
        with connector_file.open("r", encoding="utf-8") as fh:
            payload = json.load(fh)
        return payload.get("name")
    except Exception:
        return None


def wait_for_connect_api(timeout_seconds=60, poll_seconds=3):
    """Wait until Debezium Connect REST API becomes ready."""
    print("\nWaiting for Debezium Connect API (http://localhost:8083)...")
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        ok, stdout, _ = run_capture('curl.exe -s -o NUL -w "%{http_code}" http://localhost:8083/connectors')
        if ok and stdout == "200":
            print("Info: Debezium Connect API is ready")
            return True
        time.sleep(poll_seconds)

    print("Error: Debezium Connect API did not become ready in time")
    return False


def connector_exists(connector_name):
    """Check if a Debezium connector exists."""
    ok, stdout, _ = run_capture(
        f'curl.exe -s -o NUL -w "%{{http_code}}" http://localhost:8083/connectors/{connector_name}'
    )
    return ok and stdout == "200"


def start_docker():
    """Start Docker infrastructure."""
    print("\nStarting Docker infrastructure...")
    if not check_tool_available("docker"):
        print("Warning: Docker not found in PATH (optional for standalone mode)")
        return False

    compose_file = Path("docker/docker-compose.yml")
    cmd = f"docker compose -f {compose_file} up -d" if compose_file.exists() else "docker compose up -d"
    return run_command(cmd, optional=False)


def create_kafka_topics():
    """Create Kafka topics using bash or Docker."""
    print("\nCreating Kafka topics...")

    compose_file = Path("docker/docker-compose.yml")
    if sys.platform == "win32" and compose_file.exists() and check_tool_available("docker"):
        print("Info: Using docker to create topics via container script")
        return run_command(
            f"docker compose -f {compose_file} exec -T kafka bash /topic-init.sh",
            optional=True,
        )

    if check_tool_available("bash"):
        return run_command("bash infrastructure/kafka-topics/create_topics.sh", optional=True)

    print("Warning: Cannot create Kafka topics (bash not available)")
    return False


def register_debezium():
    """Register Debezium connector."""
    print("\nRegistering Debezium connector...")

    compose_file = Path("docker/docker-compose.yml")
    if sys.platform == "win32":
        connector_file = Path("infrastructure/debezium/retail-connector.json")
        connector_name = get_connector_name(connector_file) if connector_file.exists() else None
        if not connector_name:
            print("Error: Could not read Debezium connector name from JSON")
            return False

        if not wait_for_connect_api():
            return False

        if connector_exists(connector_name):
            print(f"Info: Debezium connector '{connector_name}' already exists")
            return True

        if connector_file.exists() and check_tool_available("curl"):
            print("Info: Registering Debezium connector using local curl")
            created = run_command(
                f'curl.exe --fail --show-error --max-time 30 -s -o NUL -w "%{{http_code}}" '
                f'-X POST -H "Content-Type: application/json" '
                f'--data "@{connector_file}" http://localhost:8083/connectors',
                optional=False,
            )
            if not created and connector_exists(connector_name):
                print(f"Info: Debezium connector '{connector_name}' appears to exist after POST")
                return True
            return created or connector_exists(connector_name)

        if check_tool_available("docker") and compose_file.exists():
            print("Info: Registering Debezium connector from connect container")
            created = run_command(
                f'docker compose -f {compose_file} exec -T connect bash -lc '
                f'"curl -X POST -H \\"Content-Type: application/json\\" '
                f'--data @/kafka/connect/retail-connector.json http://localhost:8083/connectors"',
                optional=False,
            )
            if not created and connector_exists(connector_name):
                print(f"Info: Debezium connector '{connector_name}' appears to exist after POST")
                return True
            return created or connector_exists(connector_name)

        print("Warning: Could not register Debezium connector on Windows (curl/docker unavailable)")
        return False

    if check_tool_available("bash"):
        return run_command("bash infrastructure/debezium/register_connector.sh", optional=False)

    print("Warning: Bash not found, skipping Debezium registration")
    return False


def start_spark_jobs():
    """Start Spark streaming jobs."""
    print("\nStarting Spark streaming jobs...")

    spark_submit = None
    if check_tool_available("spark-submit"):
        spark_submit = "spark-submit"
    else:
        spark_home = os.environ.get("SPARK_HOME")
        if spark_home:
            spark_cmd = Path(spark_home) / "bin" / "spark-submit"
            if spark_cmd.exists():
                print(f"Info: Found spark-submit under SPARK_HOME ({spark_cmd})")
                spark_submit = str(spark_cmd)

    if not spark_submit:
        print("Warning: spark-submit not found in PATH or SPARK_HOME/bin")
        print("Info: Falling back to Python module invocation for each job")

    jobs = [
        "streaming_jobs/bronze/bronze_stream.py",
        "streaming_jobs/silver/orders_stream.py",
        "streaming_jobs/silver/products_stream.py",
        "streaming_jobs/silver/inventory_stream.py",
        "streaming_jobs/silver/customer_scd2_stream.py",
        "streaming_jobs/gold/real_time_sales_agg.py",
        "streaming_jobs/gold/revenue_by_store_stream.py",
        "streaming_jobs/gold/inventory_alert_stream.py",
        "streaming_jobs/gold/customer_lifetime_value_stream.py",
    ]

    for job in jobs:
        if not Path(job).exists():
            print(f"Warning: Job file not found: {job}")
            continue

        if spark_submit:
            run_command(f"{spark_submit} {job}", wait=False, optional=True)
        else:
            module = job.replace("/", ".").removesuffix(".py")
            run_command(f'"{sys.executable}" -m {module}', wait=False, optional=True)

        time.sleep(2)

    return True


def start_event_generator():
    """Start the event generator."""
    print("\nStarting event generator...")
    run_command(f'"{sys.executable}" -m event_generator.run_generator', wait=False, optional=True)
    return True


def show_system_info():
    """Display system information and available tools."""
    print("\nSystem information:")
    print(f"  OS: {sys.platform}")
    print(f"  Python: {sys.version.split()[0]}")
    print(f"  Python Exe: {sys.executable}")
    print(f"  Working Dir: {os.getcwd()}")
    print()
    print("Available tools:")

    tools = ["docker", "docker-compose", "spark-submit", "bash", "python", "pip"]
    for tool in tools:
        status = "YES" if check_tool_available(tool) else "NO"
        print(f"  [{status}] {tool}")
    print()


def show_menu():
    """Show startup menu."""
    print("\n" + "=" * 50)
    print(" Retail Streaming Data Processing Platform")
    print("=" * 50)
    print("\nSelect startup mode:")
    print("  1) Full Stack (Docker + Spark + Event Gen)")
    print("  2) Standalone Python (No Docker/Spark)")
    print("  3) Skip startup, diagnostics only")
    print("  4) Exit")
    print()


def main():
    show_system_info()

    while True:
        show_menu()
        try:
            choice = input("Enter your choice (1-4): ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nExiting...")
            sys.exit(0)

        if choice == "1":
            print("\n" + "=" * 50)
            print(" Starting Full Stack")
            print("=" * 50)

            if not start_docker():
                print("\nFull Stack startup failed: Docker services could not be started.")
                print("Fix Docker issues and retry.")
                continue

            print("\nWaiting 20 seconds for services to stabilize...")
            time.sleep(20)

            required_before_bootstrap = ["zookeeper", "kafka", "postgres"]
            if not verify_required_containers(required_before_bootstrap):
                print("\nStartup aborted before topic/connector setup.")
                run_command("docker logs --tail 80 kafka", optional=True)
                continue

            create_kafka_topics()
            if not register_debezium():
                print("\nStartup aborted because Debezium connector registration failed.")
                run_command("docker logs --tail 80 debezium-connect", optional=True)
                continue

            required_after_bootstrap = ["kafka", "debezium-connect"]
            if not verify_required_containers(required_after_bootstrap):
                print("\nStartup aborted before Spark/Event Generator because Kafka stack is unhealthy.")
                run_command("docker logs --tail 80 kafka", optional=True)
                run_command("docker logs --tail 80 debezium-connect", optional=True)
                continue

            start_spark_jobs()
            time.sleep(5)
            start_event_generator()

            print("\nPlatform startup flow completed successfully")
            print("Monitor via:")
            print("  - Kafka: localhost:9092")
            print("  - Spark UI: localhost:4040")
            print("  - Grafana: localhost:3000")
            break

        elif choice == "2":
            print("\n" + "=" * 50)
            print(" Starting Standalone Mode (Python only)")
            print("=" * 50)
            start_event_generator()
            print("\nEvent generator started")
            print(f"Run jobs manually with: {sys.executable} -m streaming_jobs.bronze.bronze_stream")
            break

        elif choice == "3":
            print("Diagnostics complete. Exiting...")
            break

        elif choice == "4":
            print("Exiting...")
            sys.exit(0)

        else:
            print("Invalid choice. Please try again.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\nPlatform startup interrupted. Exiting...")
        sys.exit(0)
