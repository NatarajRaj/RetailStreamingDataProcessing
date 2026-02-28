# Scaling Strategy

## Overview

This document describes the scaling architecture and strategies for the Retail Streaming Data Processing platform. It covers horizontal and vertical scaling, partition strategies, and performance optimization techniques.

## Architecture Layers

```
┌─────────────────────────────────────────────────────────────┐
│                    DATA SOURCES                             │
│    (POS, Inventory, Customers, Orders - via CDC/Kafka)      │
└────────────────────────┬────────────────────────────────────┘
                         │
         ┌───────────────┴────────────────┐
         │      KAFKA CLUSTER             │
         │  (Partitioned Topics)          │
         └───────────────┬────────────────┘
                         │
         ┌───────────────┴────────────────────────────┐
         │         SPARK STREAMING JOBS               │
         ├────────────────────────────────────────────┤
         │ Bronze (Raw)   → Silver (Cleaned)          │
         │ → Gold (Agg)   → Sinks (Delta/Lakehouse)   │
         └───────────────┬────────────────────────────┘
                         │
         ┌───────────────┴────────────────┐
         │      OUTPUT SINKS              │
         │  (Delta Lake, Data Warehouse)  │
         └────────────────────────────────┘
```

## Scaling Dimensions

### 1. **Kafka Topic Partitions**

Kafka is the event distribution backbone. Partition strategy directly affects throughput and parallelism.

#### Partition Count Calculation

```
Partitions = max(
    ceil(Peak Throughput MB/s / Single Partition MB/s),
    Number of Spark Tasks,
    Number of Consumer Groups
)
```

#### Topic Configuration

| Topic | Partitions | Replication | Reason |
|-------|-----------|-------------|--------|
| `orders` | 12 | 3 | High volume (2K events/sec) |
| `payments` | 8 | 3 | Moderate volume (1K events/sec) |
| `inventory` | 6 | 3 | Lower frequency (500 events/sec) |
| `customers` | 4 | 3 | CDC-based, lower rate |

**Key Rules:**
- Start with `2 × number_of_spark_executors`
- Add 20% buffer for future growth
- Never change partition count (creates new topic if needed)

### 2. **Spark Executor Scaling**

#### Recommended Configuration

```yaml
# For moderate workload (1-2GB throughput per min)
executors: 8-12
executor_cores: 4
executor_memory: 4GB
driver_memory: 2GB
shuffle_partitions: 200

# For high workload (5-10GB throughput per min)
executors: 20-32
executor_cores: 8
executor_memory: 8GB
driver_memory: 4GB
shuffle_partitions: 500

# For massive scale (50GB+ throughput per min)
executors: 64-128+
executor_cores: 16
executor_memory: 16GB
driver_memory: 8GB
shuffle_partitions: 2000
```

#### Task Distribution Formula

```
Number of Tasks = Kafka Partitions × Max Parallelism Per Partition
Ideal Tasks Per Executor = Total Tasks / Number of Executors
Target: 100-200 tasks per executor for optimal performance
```

### 3. **Streaming Query Parallelism**

**Bronze Layer:**
```python
spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "orders,payments,inventory,customers") \
    .option("startingOffsets", "latest") \
    .option("maxOffsetsPerTrigger", "50000") \  # Backpressure control
    .load()
```

**Silver Layer:**
```python
df.writeStream \
    .format("delta") \
    .option("checkpointLocation", "/checkpoints/silver/orders") \
    .option("mergeSchema", "false") \
    .mode("append") \
    .trigger(processingTime="30 seconds") \  # Micro-batch window
    .start()
```

**Gold Layer (Aggregations):**
```python
# Use window aggregations for better parallelism
df.withWatermark("event_time", "5 minutes") \
    .groupBy(
        F.window("event_time", "1 minute"),
        "store_id"
    ) \
    .agg(
        F.sum("amount").alias("total_revenue"),
        F.count("*").alias("transaction_count")
    ) \
    .writeStream \
    .trigger(processingTime="60 seconds") \
    .start()
```

## Scaling Strategies

### Horizontal Scaling

#### Add More Kafka Partitions
1. Create new topic with higher partition count
2. Migrate data gradually using Kafka MirrorMaker or custom replication
3. Update consumer groups to use new topic
4. Scale Spark from 8 to 20+ executors

#### Add More Spark Executors
- **Kubernetes/YARN**: Increase replica count in Helm chart or YARN queue
- **Databricks**: Adjust autoscaling policy
- **AWS EMR**: Modify scaling group size

```bash
# Example: Scale Spark cluster on Kubernetes
kubectl scale deployment spark-streaming-driver --replicas=32
kubectl scale deployment spark-worker --replicas=64
```

### Vertical Scaling

- Increase executor memory: 4GB → 8GB → 16GB
- Increase executor cores: 4 → 8 → 16 per executor
- Use faster storage (SSD for shuffle)
- Upgrade to higher-compute instance types

### Backpressure Handling

```yaml
# Control data influx to prevent memory overflow
maxOffsetsPerTrigger: 50000        # Max records per microbatch
fetchMaxBytes: 52428800             # 50MB fetch limit
fetch.min.bytes: 1                  # Minimum fetch size
fetch.max.wait.ms: 1000             # Wait time for batching
```

## Performance Constraints & Limits

### Per-Node Limits
| Resource | Limit | Notes |
|----------|-------|-------|
| Memory | 128GB | Leave 20% for OS |
| CPU Cores | 32 | Hyperthreading on 16 physical cores |
| Network | 10Gbps | Sufficient for 1.25GB/s throughput |
| Storage I/O | 500MB/s | Checkpoints + shuffle |

### Spark Limits
| Setting | Max Value | Recommended |
|---------|-----------|------------|
| Executors | 128+ | 20-64 for most workloads |
| Executor Memory | 64GB | 8-16GB per executor |
| Shuffle Partitions | 10,000 | 200-2,000 for streaming |
| Tasks Per Executor | 1,000s | 100-500 active |

## Monitoring Scaling Health

### Key Metrics

1. **Throughput**
   - Events/second processed
   - MB/second through Kafka
   - Alert if < Target Throughput

2. **Latency**
   - End-to-end processing delay
   - Microbatch duration
   - Alert if > 2× expected

3. **Resource Utilization**
   - CPU utilization per executor (target: 60-80%)
   - Memory usage (avoid > 85%)
   - Shuffle disk I/O (monitor for bottlenecks)

4. **Backlog / Lag**
   - Kafka consumer lag per topic partition
   - Alert if lag growing

### Dashboard Queries

```promql
# CPU utilization
rate(container_cpu_usage_seconds_total[5m]) * 100

# Memory usage
container_memory_usage_bytes / container_spec_memory_limit_bytes * 100

# Spark streaming processing rate
rate(spark_streaming_records_input_rate[1m])

# Kafka lag
kafka_consumer_lag_sum
```

## Load Testing & Capacity Planning

### Test Scenarios

1. **Normal Load**: 1K events/sec, 8 Spark executors
2. **Peak Load**: 5K events/sec, 20 Spark executors
3. **Stress Test**: 20K events/sec, 64 Spark executors
4. **Chaos Test**: Reorder, duplicates, delays (5% of events)

### Running Load Tests

```bash
# 1. Use load_test_stream.py to generate events
python scripts/load_test_stream.py --rate 5000 --duration 600

# 2. Monitor metrics
watch -n 5 'kubectl get pods -l app=spark'

# 3. Check Kafka lag
kafka-consumer-groups --bootstrap-server kafka:9092 --group streaming-job --describe

# 4. Validate end-to-end latency
SELECT MAX(processing_time - event_time) FROM delta_table;
```

## Cost Optimization

### For Cloud Deployments (AWS/GCP/Azure)

1. **Use spot instances** for worker nodes (save 60-70%)
2. **Auto-scale down** during off-peak hours
3. **Prefer ARM-based instances** (graviton, cheaper)
4. **Batch similar jobs** on shared cluster

### Resource Allocation Example

```yaml
# Minimum production setup ($2-3K/month on AWS)
kafka_brokers: 3 nodes, m5.large
spark_workers: 8 nodes, r5.2xlarge
monitors: t3.medium

# Recommended production setup ($5-8K/month)
kafka_brokers: 5 nodes, m6i.2xlarge
spark_workers: 16 nodes, r6i.4xlarge
monitors: t3.large + dedicated prometheus

# Enterprise setup ($15-30K/month)
kafka_brokers: 9 nodes, m6i.4xlarge
spark_workers: 32-64 nodes, r6i.8xlarge or c6i.8xlarge
monitors: Multi-zone Prometheus + Grafana + alerting
```

## Scaling Checklist

- [ ] Start with 4 Spark executors, 4 Kafka partitions (baseline)
- [ ] Monitor throughput and latency under target load
- [ ] If throughput < target: Increase Kafka partitions + Spark executors equally
- [ ] If latency > acceptable: Reduce `maxOffsetsPerTrigger` or increase cores
- [ ] Set up autoscaling in Kubernetes/YARN
- [ ] Configure alerts for lag, CPU, memory, throughput
- [ ] Run load tests monthly
- [ ] Document any custom tuning applied

## References

- [Spark Structured Streaming Tuning](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html#tuning)
- [Kafka Performance Tuning](https://kafka.apache.org/documentation.html#performanceconfigs)
- [Delta Lake Optimization](https://docs.delta.io/latest/optimizations/index.html)
