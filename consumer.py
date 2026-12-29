from threading import Event, Lock, Thread
import json
from confluent_kafka import Consumer, KafkaError, OFFSET_BEGINNING

def replay_partitions(consumer, partitions):
    for partition in partitions:
        partition.offset = OFFSET_BEGINNING
    consumer.assign(partitions)

def consume_order(orders,stop_event,orders_lock, group_id="kitchen-board"):
    consumer = Consumer({
    "bootstrap.servers": "127.0.0.1:9092",
    "broker.address.family": "v4",
     "group.id": group_id,
    "auto.offset.reset": "earliest",
})
    try:
        if group_id == "kitchen-board":
            consumer.subscribe(["pos.orders"], on_assign=replay_partitions)
        else:
            consumer.subscribe(["pos.orders"])
      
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
    consume_order({}, Event(), Lock(), group_id="board-dev")