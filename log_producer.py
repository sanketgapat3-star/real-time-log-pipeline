"""
log_producer.py
---------------
Simulates real-time application log generation and sends
structured log events to AWS Kinesis Data Stream.

Run: python log_producer.py --stream my-log-stream --region ap-south-1
"""

import boto3
import json
import random
import time
import uuid
import argparse
import logging
from datetime import datetime, timezone

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# Simulated service config
SERVICES     = ["auth-service", "payment-service", "order-service", "catalog-service", "user-service"]
ENDPOINTS    = ["/login", "/checkout", "/orders", "/products", "/profile", "/cart", "/search"]
HTTP_METHODS = ["GET", "POST", "PUT", "DELETE"]
STATUS_CODES = [200, 200, 200, 200, 201, 400, 401, 403, 404, 500]  # weighted towards 200
USER_AGENTS  = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
    "okhttp/4.9.0",
    "python-requests/2.28.0",
]
IP_POOL = [f"192.168.{random.randint(0,255)}.{random.randint(1,254)}" for _ in range(50)]


def generate_log_event() -> dict:
    """Generate a single realistic application log event."""
    status = random.choice(STATUS_CODES)
    return {
        "event_id":      str(uuid.uuid4()),
        "timestamp":     datetime.now(timezone.utc).isoformat(),
        "service":       random.choice(SERVICES),
        "endpoint":      random.choice(ENDPOINTS),
        "http_method":   random.choice(HTTP_METHODS),
        "status_code":   status,
        "response_time_ms": random.randint(20, 2000) if status == 200 else random.randint(500, 5000),
        "user_id":       f"user_{random.randint(1000, 9999)}",
        "session_id":    str(uuid.uuid4())[:8],
        "ip_address":    random.choice(IP_POOL),
        "user_agent":    random.choice(USER_AGENTS),
        "bytes_sent":    random.randint(200, 50000),
        "error_message": None if status < 400 else f"Error {status}: {'Not Found' if status==404 else 'Internal Server Error' if status==500 else 'Unauthorized'}",
        "region":        "ap-south-1",
    }


def send_to_kinesis(client, stream_name: str, event: dict) -> bool:
    """Send a single event to Kinesis Data Stream."""
    try:
        response = client.put_record(
            StreamName=stream_name,
            Data=json.dumps(event).encode("utf-8"),
            PartitionKey=event["service"],   # partition by service for ordering
        )
        logger.info(f"Sent event {event['event_id'][:8]}... | shard: {response['ShardId']}")
        return True
    except Exception as e:
        logger.error(f"Failed to send event: {e}")
        return False


def run_producer(stream_name: str, region: str, rate: float = 1.0, max_events: int = None):
    """
    Continuously produce log events and send to Kinesis.

    Args:
        stream_name: Kinesis stream name
        region:      AWS region
        rate:        events per second
        max_events:  stop after N events (None = run forever)
    """
    client = boto3.client("kinesis", region_name=region)
    logger.info(f"Starting producer → stream: {stream_name} @ {rate} events/sec")

    count = 0
    try:
        while True:
            event = generate_log_event()
            send_to_kinesis(client, stream_name, event)
            count += 1

            if max_events and count >= max_events:
                logger.info(f"Reached max events ({max_events}). Stopping.")
                break

            time.sleep(1.0 / rate)

    except KeyboardInterrupt:
        logger.info(f"Producer stopped. Total events sent: {count}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kinesis Log Producer")
    parser.add_argument("--stream",     required=True,       help="Kinesis stream name")
    parser.add_argument("--region",     default="ap-south-1",help="AWS region")
    parser.add_argument("--rate",       type=float, default=2.0, help="Events per second")
    parser.add_argument("--max-events", type=int,   default=None, help="Max events to send")
    args = parser.parse_args()

    run_producer(args.stream, args.region, args.rate, args.max_events)
