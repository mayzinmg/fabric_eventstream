import json

from confluent_kafka import Consumer,KafkaError

def main():
    consumer = Consumer({
        'bootstrap.servers': '127.0.0.1:9092',
        'group.id': 'board-dev','auto.offset.reset': 'earliest'
    })
    consumer.subscribe(['pos.orders'])
    orders = {}
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                print(f"End of partition reached {msg.partition()}")
            else:
                print(f"Error occurred: {msg.error().str()}")
        else:
            print(f"Received message: {msg.value().decode('utf-8')}")
            print(f"Partition={msg.partition()} Offset={msg.offset()}")
            order = json.loads(msg.value())

            if order["event_type"] != "OrderPlaced":
                continue

            order_id = order["order_id"]
            order["status"] = "Incoming"
            orders[order_id] = order

            print(
                f"Order={order_id} | "
                f"Partition={msg.partition()} Offset={msg.offset()} | "
                f"Unique orders={len(orders)}"
            )
   
            
if __name__ == "__main__":
    main()