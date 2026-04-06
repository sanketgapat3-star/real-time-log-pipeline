"""
lambda_processor.py
-------------------
AWS Lambda function triggered by Kinesis Data Stream.
Transforms, enriches, and validates raw log events,
then writes partitioned Parquet files to S3.

Deploy as a Lambda with Kinesis trigger, or run locally for testing.
"""

import boto3
import json
import base64
import logging
import os
from datetime import datetime
from io import BytesIO
from typing import List, Dict, Any

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger()
logger.setLevel(logging.INFO)

S3_BUCKET   = os.environ.get("S3_BUCKET", "your-data-lake-bucket")
S3_PREFIX   = os.environ.get("S3_PREFIX", "logs/processed")
AWS_REGION  = os.environ.get("AWS_REGION", "ap-south-1")

s3_client = boto3.client("s3", region_name=AWS_REGION)


# ── Schema definition ────────────────────────────────────────────────────────
SCHEMA = pa.schema([
    pa.field("event_id",         pa.string()),
    pa.field("timestamp",        pa.string()),
    pa.field("service",          pa.string()),
    pa.field("endpoint",         pa.string()),
    pa.field("http_method",      pa.string()),
    pa.field("status_code",      pa.int32()),
    pa.field("response_time_ms", pa.int32()),
    pa.field("user_id",          pa.string()),
    pa.field("session_id",       pa.string()),
    pa.field("ip_address",       pa.string()),
    pa.field("user_agent",       pa.string()),
    pa.field("bytes_sent",       pa.int32()),
    pa.field("error_message",    pa.string()),
    pa.field("region",           pa.string()),
    # enriched fields
    pa.field("is_error",         pa.bool_()),
    pa.field("error_category",   pa.string()),
    pa.field("date_partition",   pa.string()),
    pa.field("hour_partition",   pa.string()),
])


def decode_kinesis_records(event: Dict) -> List[Dict]:
    """Decode base64-encoded Kinesis records into Python dicts."""
    records = []
    for record in event.get("Records", []):
        try:
            payload = base64.b64decode(record["kinesis"]["data"]).decode("utf-8")
            records.append(json.loads(payload))
        except Exception as e:
            logger.warning(f"Failed to decode record: {e}")
    return records


def validate_record(record: Dict) -> bool:
    """Basic validation — ensure required fields exist."""
    required = ["event_id", "timestamp", "service", "status_code"]
    return all(field in record for field in required)


def enrich_record(record: Dict) -> Dict:
    """Enrich raw log with derived fields."""
    status = record.get("status_code", 0)
    ts = record.get("timestamp", datetime.utcnow().isoformat())

    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except Exception:
        dt = datetime.utcnow()

    record["is_error"]       = status >= 400
    record["error_category"] = (
        "client_error" if 400 <= status < 500
        else "server_error" if status >= 500
        else "success"
    )
    record["date_partition"] = dt.strftime("%Y-%m-%d")
    record["hour_partition"] = dt.strftime("%H")
    record["error_message"]  = record.get("error_message") or ""

    return record


def records_to_parquet(records: List[Dict]) -> bytes:
    """Convert list of dicts to in-memory Parquet bytes."""
    columns = {field.name: [] for field in SCHEMA}

    for rec in records:
        for field in SCHEMA:
            val = rec.get(field.name)
            # cast to correct type
            if field.type == pa.int32():
                val = int(val) if val is not None else 0
            elif field.type == pa.bool_():
                val = bool(val) if val is not None else False
            else:
                val = str(val) if val is not None else ""
            columns[field.name].append(val)

    table = pa.table(columns, schema=SCHEMA)
    buf = BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


def upload_to_s3(parquet_bytes: bytes, date_partition: str, hour_partition: str) -> str:
    """Upload Parquet file to S3 with Hive-style partitioning."""
    key = (
        f"{S3_PREFIX}/"
        f"date={date_partition}/"
        f"hour={hour_partition}/"
        f"batch_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.parquet"
    )
    s3_client.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=parquet_bytes,
        ContentType="application/octet-stream",
    )
    logger.info(f"Uploaded {len(parquet_bytes)/1024:.1f} KB → s3://{S3_BUCKET}/{key}")
    return key


def lambda_handler(event: Dict, context: Any) -> Dict:
    """
    Main Lambda entry point.
    Triggered by Kinesis Data Stream.
    """
    logger.info(f"Processing {len(event.get('Records', []))} Kinesis records")

    # 1. Decode
    records = decode_kinesis_records(event)

    # 2. Validate
    valid_records = [r for r in records if validate_record(r)]
    logger.info(f"Valid: {len(valid_records)} / {len(records)}")

    if not valid_records:
        return {"statusCode": 200, "body": "No valid records to process"}

    # 3. Enrich
    enriched = [enrich_record(r) for r in valid_records]

    # 4. Group by date+hour partition for efficient S3 writes
    partitions: Dict[str, List[Dict]] = {}
    for rec in enriched:
        key = f"{rec['date_partition']}_{rec['hour_partition']}"
        partitions.setdefault(key, []).append(rec)

    # 5. Write partitioned Parquet to S3
    uploaded = []
    for partition_key, partition_records in partitions.items():
        date_p, hour_p = partition_key.split("_", 1)
        parquet_bytes = records_to_parquet(partition_records)
        s3_key = upload_to_s3(parquet_bytes, date_p, hour_p)
        uploaded.append(s3_key)

    return {
        "statusCode": 200,
        "body": json.dumps({
            "processed": len(valid_records),
            "partitions_written": len(uploaded),
            "s3_keys": uploaded,
        })
    }


# ── Local testing ─────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import sys
    sys.path.insert(0, "..")
    from producer.log_producer import generate_log_event

    # Simulate a Kinesis event batch
    mock_records = [generate_log_event() for _ in range(10)]
    mock_kinesis_event = {
        "Records": [
            {
                "kinesis": {
                    "data": base64.b64encode(json.dumps(r).encode()).decode()
                }
            }
            for r in mock_records
        ]
    }

    print("Testing Lambda processor locally...")
    result = lambda_handler(mock_kinesis_event, None)
    print(json.dumps(result, indent=2))
