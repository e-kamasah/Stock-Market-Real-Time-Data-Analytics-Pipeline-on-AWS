import json
import boto3
import base64
from decimal import Decimal

# Initialize AWS resources
dynamodb = boto3.resource('dynamodb')
table = dynamodb.Table('your table name')

s3 = boto3.client('s3')
BUCKET_NAME = "your bucket name"

sns = boto3.client('sns')
SNS_TOPIC_ARN = "Your topic here"

def lambda_handler(event, context):
    for record in event['Records']:
        try:
            # ---- Decode base64 Kinesis data ----
            raw_data = base64.b64decode(record['kinesis']['data']).decode('utf-8')
            payload = json.loads(raw_data)
            print(f"Processing record: {payload}")

            # ---- Compute metrics ----
            price_change = round(payload["price"] - payload["previous_close"], 2)
            price_change_percent = round((price_change / payload["previous_close"]) * 100, 2)
            is_anomaly = "Yes" if abs(price_change_percent) > 5 else "No"
            moving_average = (payload["open"] + payload["high"] + payload["low"] + payload["price"]) / 4

            # ---- Store raw data in S3 ----
            s3_key = f"raw-data/{payload['symbol']}/{payload['timestamp'].replace(':','-')}.json"
            s3.put_object(
                Bucket=BUCKET_NAME,
                Key=s3_key,
                Body=json.dumps(payload),
                ContentType='application/json'
            )
            print(f"Raw data saved to S3: {s3_key}")

            # ---- Store enriched data in DynamoDB ----
            item = {
                "symbol": payload["symbol"],
                "timestamp": payload["timestamp"],
                "open": Decimal(str(payload["open"])),
                "high": Decimal(str(payload["high"])),
                "low": Decimal(str(payload["low"])),
                "price": Decimal(str(payload["price"])),
                "previous_close": Decimal(str(payload["previous_close"])),
                "volume": int(payload["volume"]),
                "change": Decimal(str(price_change)),
                "change_percent": Decimal(str(price_change_percent)),
                "moving_average": Decimal(str(moving_average)),
                "anomaly": is_anomaly
            }
            table.put_item(Item=item)
            print(f"Stored in DynamoDB: {item}")

            # ---- Publish anomaly alerts to SNS ----
            if is_anomaly == "Yes":
                alert_message = (
                    f"Anomaly detected for {payload['symbol']}!\n"
                    f"Price: {payload['price']}, Previous Close: {payload['previous_close']}\n"
                    f"Change: {price_change} ({price_change_percent}%)"
                )
                try:
                    response = sns.publish(
                        TopicArn=SNS_TOPIC_ARN,
                        Message=alert_message,
                        Subject=f"Stock Alert: {payload['symbol']}"
                    )
                    print("SNS publish response:", response)
                except Exception as e:
                    print(f"Failed to publish SNS message: {e}")

        except Exception as e:
            print(f"Error processing record: {e}")

    return {"statusCode": 200, "body": "Processing Complete"}