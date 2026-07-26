# Real-time Server Monitoring Pipeline

Streams server metrics (CPU, memory, network, disk) through Kafka, persists to CSV, and runs Spark batch jobs with sliding-window aggregation and alerting.

## How it works

```
dataset.csv → Producer → Kafka Topics → Consumers → CSVs → Spark Jobs → Alert CSVs
```

1. **Producer** reads `dataset.csv` row by row and publishes each metric to a separate Kafka topic (`topic-cpu`, `topic-mem`, `topic-net`, `topic-disk`)
2. **Consumer 1** saves CPU and memory data to CSV files
3. **Consumer 2** saves network and disk data to CSV files
4. **Spark Job 1** analyzes CPU/memory CSV → averages over sliding windows → flags alerts (CPU > 82.1%, Memory > 80.02%)
5. **Spark Job 2** analyzes network/disk CSV → max values over sliding windows → flags alerts (net_in > 3688.63, disk_io > 4166.53)

## Files

| File | Purpose |
|---|---|
| `team_47_producer.py` | Reads dataset and sends to Kafka |
| `team_47_consumer1.py` | Saves CPU + memory metrics to CSV |
| `team_47_consumer2.py` | Saves network + disk metrics to CSV |
| `team_47_spark_job_1.py` | CPU/memory aggregation and alerting |
| `team_47_spark_job_2.py` | Network/disk aggregation and alerting |
| `team_47_broker.txt` | Kafka broker setup commands |

## Dependencies

- Python 3 + kafka-python + pandas
- Apache Kafka
- Apache Spark (PySpark)

## Quick start

```bash
# 1. Start ZooKeeper and Kafka broker
# 2. Run the producer
python team_47_producer.py

# 3. Run consumers (separate terminals)
python team_47_consumer1.py
python team_47_consumer2.py

# 4. Run Spark jobs
spark-submit team_47_spark_job_1.py
spark-submit team_47_spark_job_2.py
```