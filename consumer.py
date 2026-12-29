from threading import Event, Lock, Thread
import json

from confluent_kafka import Consumer,KafkaError

def consume_order(orders,stop_event,orders_lock):
    consumer = Consumer({
    "bootstrap.servers": "127.0.0.1:9092",
    "broker.address.family": "v4",
    "group.id": "board-dev",
    "auto.offset.reset": "earliest",
})
    try:
      
        consumer.subscribe(['pos.orders'])
        while not stop_event.is_set():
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
               
                order_id = order["order_id"]
                event_type = order["event_type"]
                order["status"] = "Incoming"
                with orders_lock:
                    if event_type == "OrderPlaced":
                        orders.setdefault(order_id, {**order, "status": "Incoming"})
                    elif event_type == "OrderPreparing":
                        existing_order = orders.get(order_id)
                        if existing_order and existing_order["status"] == "Incoming":
                            orders[order_id] = {**existing_order, "status": "Preparing"}
                    elif event_type=="OrderCompleted":
                        existing_order= orders.get(order_id)
                        if existing_order and existing_order["status"] == "Preparing":
                            orders[order_id] = {**existing_order, "status": "Completed"}
                                
                print(
                    f"Order={order_id} | "
                    f"Partition={msg.partition()} Offset={msg.offset()} | "
                    f"Unique orders={len(orders)}"
                )
    finally:
        consumer.close()
            
if __name__ == "__main__":
    consume_order({},Event())