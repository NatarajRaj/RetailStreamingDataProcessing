# 🏬 Retail Enterprise Real-Time Platform

An enterprise-grade real-time retail data processing platform built using:

- Apache Kafka (KRaft)
- Debezium (Log-based CDC)
- Spark Structured Streaming
- Delta Lake (ACID Lakehouse)
- Event-time processing with Watermarks
- SCD Type 2 streaming dimensions
- Real-time aggregations
- Data Quality & DLQ handling
- Monitoring (Prometheus + Grafana)
- Terraform + Helm (Infrastructure as Code)
- CI/CD via GitHub Actions

---

## 🏗 Architecture Overview

Postgres (OLTP)
        ↓
Debezium CDC
        ↓
Kafka (Partitioned Topics)
        ↓
Spark Streaming
        ↓
Bronze → Silver → Gold (Delta Lake)
        ↓
Real-Time BI / Alerts

---

## 🚀 Features

- Exactly-once streaming
- Idempotent MERGE logic
- Watermark-based late data handling
- Stateful stream processing
- Streaming SCD2 implementation
- DLQ for invalid records
- Replay & backfill support
- Kafka lag monitoring
- Load testing & chaos simulation

---

## ⚙️ Setup

The repository includes helper scripts that orchestrate the entire pipeline or
allow you to run components individually.  Before proceeding please verify the
following prerequisites:

1. **Python 3.9+ virtual environment** with dependencies installed:
   ```bash
   python -m venv .venv
   source .venv/bin/activate    # or \.venv\Scripts\Activate.ps1 on Windows
   pip install -r requirements.txt
   ```
2. **Docker & docker-compose** (required for full-stack mode).  The compose file
   lives at `docker/docker-compose.yml` and pulls Kafka/Postgres/Connect/Spark
   images; network access is needed.
3. *(Optional)* A local Spark installation if you want to run jobs using
   `spark-submit`.  Set the `SPARK_HOME` environment variable and add
   `$SPARK_HOME/bin` to your `PATH`.

### Running the platform

From the project root run:

```powershell
& .\.venv\Scripts\Activate.ps1   # Windows
# or 'source .venv/bin/activate' on Linux/macOS
python run_platform_new.py
```

You will see a prompt with four choices:

1. **Full Stack** – start Docker services, create topics, register Debezium
   connector, launch Spark streaming jobs (either via `spark-submit` or Python
   modules), and start the event generator.
2. **Standalone Python** – only spin up the event generator; stream jobs must be
   started manually using `python -m` or `spark-submit`.
3. **Skip startup, just show diagnostics.**
4. **Exit.**

The script now handles common problems such as locating the compose file,
falling back when `spark-submit` is missing, and invoking the correct event
generator entrypoint.

### Manual operation

Individual components can be run manually if preferred:

```bash
# infrastructure
docker compose -f docker/docker-compose.yml up -d
bash infrastructure/kafka-topics/create_topics.sh
bash infrastructure/debezium/register_connector.sh

# start event generator
python -m event_generator.run_generator

# run a streaming job
python -m streaming_jobs.bronze.bronze_stream
```

Be sure to adjust bootstrap server addresses in configs when running outside
Docker (default `localhost:9092`).
