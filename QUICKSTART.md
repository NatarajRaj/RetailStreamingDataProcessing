# Quick Start Guide

## ✅ Prerequisites Installed
- Python 3.14.0
- Docker & docker-compose  
- Bash (via WSL)
- Git

## ❌ Not Installed (Optional)
- Apache Spark (need for `spark-submit`)
- pip may need reinstall

## 🚀 Running the Platform

### Option 1: Use Interactive Launcher (Recommended)

```powershell
python run_platform_new.py
```

This will show:
1. System diagnostics (available tools)
2. Interactive menu with startup options:
   - **Full Stack**: Docker + Spark + Event Generator
   - **Standalone Mode**: Python only (for development)  
   - **Diagnostics Only**: Check system setup
   - **Exit**

### Option 2: Start Docker Infrastructure

```powershell
docker compose up -d
```

Verify containers are running:
```powershell
docker ps
```

Create Kafka topics (requires bash/WSL):
```bash
bash infrastructure/kafka-topics/create_topics.sh
```

Register Debezium connector (requires bash/WSL):
```bash
bash infrastructure/debezium/register_connector.sh
```

### Option 3: Standalone Python (Development)

Start just the event generator:
```powershell
python run_platform_new.py
# Select option 2: Standalone Python Mode
```

Or manually:
```powershell
python event_generator/event_publisher.py
```

Run individual streams:
```powershell
python streaming_jobs/bronze/bronze_stream.py
python streaming_jobs/silver/orders_stream.py
```

## 📊 Architecture Layers

The platform processes data through:

1. **Event Generator** → Direct streaming source
2. **Kafka** → Message broker (12 partitions for orders)
3. **Bronze Layer** → Raw data ingestion
4. **Silver Layer** → Cleaned, deduplicated data
5. **Gold Layer** → Aggregations & analytics 
6. **Delta Lake** → Final storage

## 🔍 Monitoring

### Kafka Topics
```bash
docker exec kafka kafka-topics --list --bootstrap-server kafka:9092
```

### Docker Logs
```powershell
docker logs kafka -f
docker logs postgres -f
```

### Spark UI (if running)
- URL: `http://localhost:4040`

### Grafana Dashboards
- URL: `http://localhost:3000`
- Default: admin/admin

## 🛠️ Configuration

All settings in `configs/`:
- `app_config.yaml` - Application settings
- `spark_config.yaml` - Spark cluster config
- `kafka_config.yaml` - Kafka settings
- `logging.yaml` - Log levels

Environment variables in `.env`:
- Kafka servers and partitions
- Postgres credentials
- Spark executor memory/cores
- Data paths (Bronze/Silver/Gold)

## 📦 Installing Missing Tools

### Install pip
```powershell
python -m ensurepip --upgrade
```

### Install PySpark & Dependencies
```powershell
pip install -r requirements.txt
```

### Install Apache Spark
Download from https://spark.apache.org/downloads.html

1. Extract to `C:\spark` (or your preferred location)
2. Add to environment variables:
   - `SPARK_HOME = C:\spark`
   - Add `%SPARK_HOME%\bin` to PATH
3. Verify: `spark-submit --version`

## 🐛 Troubleshooting

### "Python was not found"
Use full path: `C:\Users\anata\AppData\Local\Programs\Python\Python314\python.exe run_platform_new.py`

### "Docker not found"
Install Docker Desktop: https://www.docker.com/products/docker-desktop

### "spark-submit not found"
1. Install Apache Spark (see above)
2. Add to PATH in Windows Settings → Environment Variables

### `.env` file errors
The `.env` file has been fixed. Should only contain `KEY=VALUE` pairs, no markdown syntax.

### WSL/Bash errors
If bash doesn't work, install WSL 2:
```powershell
wsl --install
```

## 📚 Project Structure

```
├── event-generator/          # Event sources
├── ingestion/                # CDC listeners & validation
├── streaming-jobs/
│   ├── bronze/              # Raw layer
│   ├── silver/              # Cleaned layer
│   ├── gold/                # Analytics layer
│   └── common/              # Shared utilities
├── data-quality/            # DQ rules & alerts
├── monitoring/              # Prometheus, Grafana
├── deployment/              # Docker, Terraform, Helm
├── configs/                 # YAML configurations
└── docker/                  # Docker Compose setup
```

## 🎯 Next Steps

1. Run: `python run_platform_new.py`
2. Select "Full Stack" if Docker is working
3. Monitor streams in Grafana: `http://localhost:3000`
4. Check Kafka lag and spark metrics
5. Inspect Delta Lake outputs in `/data/gold`

For detailed architecture, see:
- `docs/architecture.png` - System design
- `docs/event_flow_diagram.png` - Event processing flow
- `docs/watermark_strategy.md` - Lateness handling
- `docs/scaling_strategy.md` - Performance tuning

