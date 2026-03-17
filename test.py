import boto3
import json

# Initialize Kinesis client
kinesis = boto3.client('kinesis', region_name="us-east-1")

# Test payload with >5% price change (should trigger anomaly alert)
payload = {
    "symbol": "TSLA",
    "price": 800,             # Current price
    "previous_close": 750,    # Previous close
    "open": 760,
    "high": 810,
    "low": 740,
    "volume": 1200000,
    "timestamp": "2026-03-13T21:45:00Z"
}

response = kinesis.put_record(
    StreamName="StockStream",  # Replace with your stream name
    Data=json.dumps(payload),
    PartitionKey="testKey"
)

print("Record pushed:", response)