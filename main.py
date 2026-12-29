import json
import time
from confluent_kafka import Producer
from datetime import datetime, timezone
import random

class OrderPlaced:
    def __init__(self,event_type, order_id,store_id, items,amount,occurred_at):
        self.event_type = event_type
        self.order_id = order_id
        self.store_id = store_id
        self.items = items
        self.amount = amount
        self.occurred_at = occurred_at
       

order_placed = OrderPlaced("OrderPlaced", "001", "S001", ["Item1", "Item2"], 100.0, "2023-10-01T10:00:00Z")

def main():
    print(f"Event Type: {order_placed.event_type}")
    print(f"Order ID: {order_placed.order_id}")
    print(f"Store ID: {order_placed.store_id}")
    print(f"Items: {', '.join(order_placed.items)}")
    print(f"Amount: ${order_placed.amount}")
    print(f"Occurred At: {order_placed.occurred_at}")


    producer = Producer({"bootstrap.servers": "127.0.0.1:9092"})
    for i in range(10):
        
        order_placed.order_id = f"001-{i}"
        order_placed.occurred_at = datetime.now(timezone.utc).isoformat()
        json_string = json.dumps(vars(order_placed))

        producer.produce("pos.orders", key=order_placed.order_id, value=json_string)
        print(f"Queued order {order_placed.order_id}")

        if i < 9:
            time.sleep(5)

    remaining = producer.flush(10)
    if remaining:
        print(f"{remaining} message(s) still pending after 10 seconds.")
if __name__ == "__main__":
    main()