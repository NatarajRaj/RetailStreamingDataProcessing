# Watermark Strategy

## Overview

Watermarking is a critical technique in stream processing for handling **late-arriving data** and managing **event-time semantics**. This document outlines the watermark strategy for the Retail Streaming Data Processing platform.

## Key Concepts

### What is a Watermark?

A watermark is a monotonically increasing timestamp that tells the streaming engine:
- **When to consider a time window complete** and emit results
- **How much lateness to tolerate** before dropping events
- **When to finalize state** and prevent further updates

### Why Watermarks Matter

In distributed streaming systems, events don't always arrive in order. Without watermarks:
- Late data would be ignored or cause incorrect results
- Windows would remain open indefinitely
- State would grow unbounded

## Watermark Configuration

Default settings defined in `state-management/watermark_config.yaml`:

```yaml
default_watermark: "5 minutes"
late_threshold: "30 minutes"
```

### Parameters

| Parameter | Value | Description |
|-----------|-------|-------------|
| `default_watermark` | 5 minutes | How far behind event-time the watermark lags |
| `late_threshold` | 30 minutes | Maximum lateness tolerated before dropping events |

## Implementation Strategy

### 1. **Bronze Layer** (Raw Ingestion)
- No watermark enforcement; accept all data
- Preserve original event timestamps
- Track ingestion time separately

### 2. **Silver Layer** (Cleaned & Deduplicated)
- Apply **5-minute watermark**
- Handle late-arriving data with configurable grace period
- Deduplicate using event-id + event-type
- Update state for 30 minutes after window close

### 3. **Gold Layer** (Aggregations & Insights)
- Enforce stricter watermarks per use case
- Real-time sales agg: 1-minute watermark, 10-min late threshold
- Revenue by store: 5-minute watermark, 20-min late threshold
- Inventory alerts: 2-minute watermark (low latency)

## Handling Late Data

### Strategy Tiers

```
Early Data (before window)     -> TRIGGER immediate update
On-Time Data (within window)   -> MERGE into aggregation
Late Data (after grace period) -> DISCARD to dead-letter queue (DLQ)
```

### Late Data Processing

1. **Initial firing**: Window fires when watermark passes end-time
2. **Grace period**: Additional 30-minute window accepts late data
3. **Final firing**: After grace expires, no more updates accepted
4. **Allowed lateness**: Implemented in Spark Streaming structured queries

```python
# Example: Spark Structured Streaming with watermark
df.withWatermark("event_time", "5 minutes") \
  .groupBy(window("event_time", "1 minute")) \
  .agg(F.count("*").alias("count")) \
  .writeStream \
  .outputMode("update")
```

## State Management

### Checkpoint Strategy

- **Location**: `/checkpoints/{layer}/{job_name}`
- **Interval**: 60 seconds
- **Backend**: HDFS or object storage (S3/GCS)

### State Cleanup

Spark automatically removes state older than:
```
window_duration + watermark_delay + late_threshold
= 1 min + 5 min + 30 min = 36 minutes
```

## Time Semantics

### Event Time vs Processing Time

| Aspect | Event Time | Processing Time |
|--------|-----------|-----------------|
| Definition | When event occurred | When system processes it |
| Used for | Aggregations, business logic | Monitoring, SLAs |
| Watermark governs | Event time semantics | N/A |

### Ordered Execution Example

```
Event A (ts=10:00)  ──> Arrives at 10:05 (early, accepted)
Event B (ts=10:02)  ──> Arrives at 10:01 (reordered, accepted)
Event C (ts=9:58)   ──> Arrives at 10:35 (30+ min late, rejected)
                       ^^^ Dropped to DLQ
```

## Monitoring Watermark Health

Key metrics to track:

1. **Watermark Lag**: Difference between current time and watermark
   - Threshold: < 10 seconds for low-latency SLAs
   - Alert on: Lag > 5 minutes

2. **Late Data Rate**: % of events arriving after grace period
   - Target: < 0.1% (1 in 1000)
   - Alert on: > 1%

3. **Grace Period Hits**: Events saved by allowing lateness
   - Track per window
   - Adjust grace period if > 30% of data within grace

## Configuration by Use Case

### Real-Time Sales Dashboard
```yaml
watermark: "1 minute"
grace_period: "10 minutes"
reasoning: "High-frequency data, low lateness expected"
```

### End-of-Day Revenue Report
```yaml
watermark: "5 minutes"
grace_period: "2 hours"
reasoning: "Non-critical, high lateness tolerance"
```

### Inventory Low-Stock Alerts
```yaml
watermark: "30 seconds"
grace_period: "5 minutes"
reasoning: "Critical business logic, must be fast"
```

## Troubleshooting

### Issue: High Watermark Lag
- **Cause**: Slow or stalled Kafka consumer
- **Fix**: Increase parallelism, check consumer lag metrics

### Issue: Many Late Events
- **Cause**: Data sources producing out-of-order events
- **Fix**: Increase grace period or investigate source time sync

### Issue: State Growing Unbounded
- **Cause**: Watermark not advancing
- **Fix**: Ensure input data includes regular timestamps across range

## References

- [Spark Structured Streaming Watermarking](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html#handling-event-time-and-late-data)
- [Google Cloud Dataflow Model](https://www.oreilly.com/library/view/streaming-systems/9781491951478/)
