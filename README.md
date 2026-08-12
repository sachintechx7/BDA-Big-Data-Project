# DBDA — Big Data Project: Real-Time Credit Card Fraud Detection

A hybrid batch + real-time fraud detection pipeline built with PySpark, Kafka, Spark Streaming, HDFS, Hive, and Power BI, orchestrated with Airflow.

## Architecture

```
Historical CSV ──► PySpark Preprocessing ──► HDFS (Parquet)
                                                    │
                                                    ▼
                                          Hive External Tables
                                          ├── historical_transactions
                                          └── customer_master
                                                    │
Live/Test CSV ──► Kafka Producer ──► Kafka Topic "big_data_project"
                                                    │
                                                    ▼
                                      Spark Streaming Consumer
                                                    │
                                  ┌─────────────────┴─────────────────┐
                                  ▼                                   ▼
                         Historical Metrics                    Fraud Rules
                         (AVG amount per card)              10X spend / > 1000
                                  │                                   │
                                  └─────────────────┬─────────────────┘
                                                    ▼
                                        Processed Live Data
                                                    │
                                                    ▼
                                    HDFS (Parquet) /fraud_project/live_transactions
                                                    │
                                                    ▼
                                     Hive External Table: live_transactions
                                                    │
                                                    ▼
                                                Power BI
                                                    │
                                                    ▼
                                            Fraud Dashboard

                     Airflow = Scheduler / Orchestrator (daily live → historical rollover)
```

## Project Flow

### 1. Historical data pipeline (batch)
- Input: Historical_data_Final_project.csv
- Script: preprocessing.py
- Cleans data with PySpark:
  - Removes duplicate transactions using trans_num
  - Removes records with null trans_num
  - Fills missing merchant
  - Fills missing category using mode
  - Fills missing latitude/longitude using median
  - Converts and validates timestamps
  - Converts columns to correct data types
  - Creates fraud_type
- Output: Parquet at /fraud_project/historical_transactions on HDFS

### 2. Hive historical table
- External Hive table fraud_db.historical_transactions points to the HDFS Parquet location above.
- Hive provides the SQL interface over the data, e.g.:
  ```sql
  SELECT cc_num, AVG(amt)
  FROM fraud_db.historical_transactions
  GROUP BY cc_num;
  ```

### 3. Customer Master pipeline (batch)
- Input: Customer_Final_Project.csv
- Script: customermaster.py
- Cleans data with PySpark:
  - Removes duplicate customers based on cc_num
  - Removes null customer IDs
  - Fills missing customer information
  - Converts DOB
  - Creates customer_name
  - Creates risk_level
  - Converts data types
- Output: Parquet at /fraud_project/customer_master → Hive table fraud_db.customer_master

### 4. Live transaction pipeline (streaming)
- Input: Testing_data_final_1.csv
- Script: producer.py
- Kafka producer config:
  - Broker: localhost:9092
  - Topic: big_data_project
- Reads one transaction at a time, converts it to JSON, and publishes it to the Kafka topic.

### 5. Kafka as the buffer
Kafka decouples the producer from the consumer, giving the system an asynchronous streaming architecture:
```
Producer → Kafka Topic (big_data_project) → Consumer
```

### 6. Spark Streaming Consumer
- Script: consumer.py
- Listens to big_data_project using spark.readStream.
- Converts Kafka bytes → String → JSON → Spark DataFrame using from_json().

### 7. Fraud detection logic
The consumer computes each card's historical average spend from fraud_db.historical_transactions, joins it with the incoming transaction on cc_num, and applies two rules:

| Rule | Condition | Label |
|---|---|---|
| 1 | amt >= avg_historical_amt × 10 | 10X_SPENDING_FRAUD |
| 2 | amt > 1000 | LARGE_AMOUNT_FRAUD |
| Otherwise | — | NONE |

Each transaction is finally tagged is_fraud = FRAUD or NONE.

### 8. Output storage
- Processed streaming results are written as Parquet to /fraud_project/live_transactions on HDFS.
- /fraud_project/checkpoints/live_transactions stores Spark Structured Streaming offset/progress info (not transaction data) for fault recovery.
- An external Hive table fraud_db.live_transactions is created over the live Parquet location.

HDFS layout:
```
/fraud_project
├── checkpoints
├── customer_master
├── historical_transactions
└── live_transactions
```

### 9. Power BI dashboards
Power BI connects via Hive/ODBC connectivity (not directly to the Python consumer) and builds:
- Historical Dashboard — total historical transactions, total historical amount, historical fraud count, average transaction amount, fraud rate (from fraud_db.historical_transactions)
- Live Dashboard — real-time monitoring of streaming transactions, fraud count, fraud rate, fraud by category/merchant (from fraud_db.live_transactions)

### 10. Airflow orchestration
Airflow is not part of the Kafka → Spark processing path itself — it's the scheduling layer for batch jobs and the daily rollover:
```
live_transactions → append to historical_transactions → clear live_transactions → archive processed files
```
This ensures the live table starts fresh each cycle while historical data keeps accumulating.

## Tech Stack
- Processing: Python, PySpark
- Streaming: Apache Kafka, Spark Structured Streaming
- Storage: HDFS, Parquet
- Query Layer: Apache Hive (external tables)
- Orchestration: Apache Airflow
- Visualization: Power BI (via Hive connectivity)

## Repository Structure
```
.
├── Historical_data_Final_project.csv   # historical transactions (batch input)
├── Customer_Final_Project.csv          # customer master data (batch input)
├── Testing_data_final_1.csv            # live/streaming test data
├── Testing_data_synthetic_1.csv        # additional synthetic test data
├── preprocessing.py                    # PySpark batch job: historical_transactions
├── customermaster.py                   # PySpark batch job: customer_master
├── producer.py                         # Kafka producer for live transactions
├── consumer.py                         # Spark Streaming consumer + fraud detection
└── README.md
```

## How to Run

1. Preprocess historical data
   ```bash
   spark-submit preprocessing.py
   spark-submit customermaster.py
   ```
2. Create Hive external tables over /fraud_project/historical_transactions and /fraud_project/customer_master.
3. Start the Kafka broker and create the topic:
   ```bash
   kafka-topics.sh --create --topic big_data_project --bootstrap-server localhost:9092
   ```
4. Start the producer
   ```bash
   python producer.py
   ```
5. Start the Spark Streaming consumer
   ```bash
   spark-submit consumer.py
   ```
6. Create the Hive external table over /fraud_project/live_transactions.
7. Connect Power BI to Hive via ODBC and build the historical and live dashboards.
8. (Optional) Schedule the daily live → historical rollover as an Airflow DAG.

## Summary
This project implements an end-to-end fraud detection pipeline that combines batch processing of historical transaction and customer data with real-time streaming detection of fraudulent transactions, using a rule-based approach (10x historical spending deviation and large transaction amount thresholds), with results served to Power BI dashboards through Hive.
