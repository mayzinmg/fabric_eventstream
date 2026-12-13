import os
import json
import time
from confluent_kafka import Producer
from datetime import datetime, timezone
from main import OrderPlaced
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

def main():
    producer = Producer({
        "bootstrap.servers": os.environ["FABRIC_KAFKA_SERVER"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "$ConnectionString",
        "sasl.password": os.environ["FABRIC_KAFKA_CONNECTION_STRING"],
    })
    json_string = json.dumps(vars(OrderPlaced("OrderPlaced", "003", "S-LATE-LAB", ["Item1", "Item2"], 100.0, datetime.now(timezone.utc).isoformat())))
    producer.produce("esehsgfsjzsuxaqfjsl5rt_eh", key="003", value=json_string)
    producer.flush(10)

if __name__ == "__main__":
    main()
