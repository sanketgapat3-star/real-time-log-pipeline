# 🚀 Real-Time Log Ingestion & Analytics Pipeline

> **End-to-end streaming data pipeline** — AWS Kinesis → Lambda → S3 (Data Lake) → Glue → Athena  
> Processes **5M+ events/day** with automated ETL, partitioned Parquet storage, and hourly KPI dashboards.

---

## 🏗️ Architecture

```
Application Services
      │
      ▼
[Kinesis Data Stream]  ←── log_producer.py (simulates 5M+ events/day)
      │
      ▼ (trigger)
[AWS Lambda]           ←── lambda_processor.py
  • Decode & validate
  • Enrich (error category, partitions)
  • Write Parquet → S3 (partitioned by date/hour)
      │
      ▼
[Amazon S3 — Data Lake]
  logs/processed/date=YYYY-MM-DD/hour=HH/*.parquet
      │
      ▼
[AWS Glue Crawler]     ←── auto-discovers schema → Glue Catalog
      │
      ▼
[Amazon Athena]        ←── SQL analytics, DQ checks, metrics
      │
      ▼
[Apache Airflow DAG]   ←── orchestrates full pipeline hourly
```

---

## 📁 Project Structure

```
real-time-log-pipeline/
├── producer/
│   └── log_producer.py       # Kinesis event producer (simulates app logs)
├── processor/
│   └── lambda_processor.py   # Lambda: decode → enrich → write Parquet to S3
├── dags/
│   └── log_pipeline_dag.py   # Airflow DAG (hourly orchestration)
├── config/
│   └── main.tf               # Terraform: all AWS infra as code
├── queries/
│   └── analytics.sql         # Athena SQL for metrics & analysis
├── requirements.txt
└── README.md
```

---

## ⚡ Quick Start

### 1. Prerequisites
```bash
pip install -r requirements.txt
aws configure   # set your AWS credentials
terraform -v    # ensure Terraform is installed
```

### 2. Provision AWS Infrastructure
```bash
cd config/
terraform init
terraform plan
terraform apply
```
This creates: Kinesis stream, S3 bucket, Lambda function, Glue crawler, IAM roles.

### 3. Deploy Lambda
```bash
cd processor/
pip install pyarrow -t ./package
cp lambda_processor.py ./package/
cd package && zip -r ../lambda_processor.zip .
aws lambda update-function-code \
  --function-name log-pipeline-processor \
  --zip-file fileb://../lambda_processor.zip
```

### 4. Start the Producer
```bash
cd producer/
python log_producer.py --stream log-pipeline-stream --region ap-south-1 --rate 5
```

### 5. Query with Athena
```sql
-- Top 5 slowest services today
SELECT service, ROUND(AVG(response_time_ms),2) AS avg_ms
FROM logs_analytics.processed_logs
WHERE date_partition = CURRENT_DATE
GROUP BY service
ORDER BY avg_ms DESC
LIMIT 5;
```

---

## 🔑 Key Features

| Feature | Implementation |
|---|---|
| Real-time ingestion | AWS Kinesis Data Stream (1 shard) |
| Serverless processing | AWS Lambda (Python 3.11) |
| Columnar storage | Apache Parquet + Snappy compression |
| Schema management | AWS Glue Catalog + Crawler |
| SQL analytics | Amazon Athena (serverless) |
| Orchestration | Apache Airflow (hourly DAG) |
| Infrastructure as Code | Terraform modules |
| Data Quality | Automated DQ checks in Airflow |

---

## 📊 Sample Metrics Output

```
date        | service          | total_requests | error_count | avg_response_ms | p99_response_ms
2024-01-15  | payment-service  | 145,231        | 1,203       | 245.3           | 1,892.0
2024-01-15  | auth-service     | 389,012        | 892         | 98.7            | 654.2
2024-01-15  | order-service    | 201,445        | 2,341       | 412.1           | 3,201.0
```

---

## 🛠️ Tech Stack

`Python 3.11` · `AWS Kinesis` · `AWS Lambda` · `Amazon S3` · `AWS Glue` · `Amazon Athena` · `Apache Airflow` · `Terraform` · `Apache Parquet` · `PyArrow`

---

## 📝 AWS Free Tier Usage

This project is designed to stay within AWS Free Tier:
- Kinesis: 1 shard (free for first 12 months)
- Lambda: 1M requests/month free
- S3: 5GB storage free
- Athena: first 1TB queries/month = ~$5 (minimal with small datasets)
- Glue Crawler: first 1M objects free

**Estimated cost for testing: < $1/month**
