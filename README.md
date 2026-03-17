 Overview
This project demonstrates a real-time data pipeline built on AWS services to ingest, process, store, analyze, and alert on stock market data. It uses Amazon Kinesis for ingestion, AWS Lambda for processing, DynamoDB for structured storage, S3 + Athena for historical analysis, and SNS for real-time alerts.

⚙️ Prerequisites
- IAM Roles: Defined with the principle of least privilege.
- Lambda role with permissions for Kinesis, DynamoDB, S3, and SNS.

- Amazon Kinesis: Stream created (StockStream) with 1 shard to minimize cost.

- Amazon S3: Bucket created for long-term storage of raw stock ticks.

- Amazon DynamoDB: Table (StockData) created with symbol as partition key and timestamp as sort key.

- Amazon Athena + Glue: Glue database and table schema defined to query archived JSON data in S3.

- Amazon SNS: Topic created (StockAlertsTopic) with email subscription for anomaly notifications.

🚀 Workflow
- Producer Script
- Python script using yfinance to fetch stock prices (AAPL, TSLA, MSFT, AMZN).
- Runs only during U.S. trading hours (9:30 AM–4:00 PM ET, weekdays).
- Sends JSON payloads into Kinesis stream.

- Consumer Lambda (StockConsumerLambda)
- Triggered by Kinesis.
- Processes records, detects anomalies, writes structured data to DynamoDB, archives raw data to S3, and publishes alerts to SNS.
- Storage & Analytics
- DynamoDB: Fast lookups for processed records.
- S3: Durable, low-cost storage of raw events.
- Athena: SQL queries over historical data via Glue schema.
- Alerts
- SNS sends real-time notifications (e.g., anomaly detected for TSLA with >5% price change).

🧪 Testing
- SNS integration tested by manually pushing a record with a large price jump into Kinesis.
- Lambda detected the anomaly and published an alert, which was successfully delivered via email.
