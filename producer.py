import boto3
import json
import yfinance as yf
import time
from datetime import datetime
import pytz

kinesis = boto3.client('kinesis', region_name='us-east-1')
symbols = ["AAPL", "TSLA", "MSFT", "AMZN"]

def market_open():
    # US Eastern Time
    eastern = pytz.timezone("US/Eastern")
    now = datetime.now(eastern)
    # Regular trading hours: 9:30 AM – 4:00 PM ET
    return now.weekday() < 5 and (9 <= now.hour < 16 or (now.hour == 9 and now.minute >= 30))

def get_stock_data(symbol):
    stock = yf.Ticker(symbol)
    data = stock.history(period="1d", interval="1m")
    if not data.empty:
        price = data.tail(1)['Close'].values[0]
        return {"symbol": symbol, "price": float(price)}
    else:
        raise ValueError(f"No live data for {symbol}")

def send_to_kinesis(data):
    response = kinesis.put_record(
        StreamName="StockStream",
        Data=json.dumps(data),
        PartitionKey=data["symbol"]
    )
    print(f"Sent {data} → ShardId: {response['ShardId']}")

if __name__ == "__main__":
    while True:
        if market_open():
            for symbol in symbols:
                try:
                    stock_data = get_stock_data(symbol)
                    send_to_kinesis(stock_data)
                except Exception as e:
                    print(f"Error fetching {symbol}: {e}")
        else:
            print("Market closed — waiting for trading hours.")
        time.sleep(10)