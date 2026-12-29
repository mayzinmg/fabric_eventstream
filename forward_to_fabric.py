import os
from confluent_kafka import Consumer, Producer
from dotenv import load_dotenv

load_dotenv()
def main():
    fabric_producer = Producer({
        "bootstrap.servers": os.environ["FABRIC_KAFKA_SERVER"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "$ConnectionString",
        "sasl.password": os.environ["FABRIC_KAFKA_CONNECTION_STRING"],
    })
    local_consumer = Consumer({
        "bootstrap.servers": "127.0.0.1:9092",
        "group.id": "fabric-forwarder",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    try:
        local_consumer.subscribe(["pos.orders"])
        print("Forwarding pos.orders to Fabric. Press Ctrl+C to stop.")
        while True:
            message = local_consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))

            delivery_results = []
            fabric_producer.produce(
                "esehsgfsjzsuxaqfjsl5rt_eh",
                key=message.key(),
                value=message.value(),
                on_delivery=lambda error, _: delivery_results.append(error),
            )
            fabric_producer.flush(15)

            if not delivery_results or delivery_results[0] is not None:
                error = delivery_results[0] if delivery_results else "timed out"
                raise RuntimeError(f"Fabric delivery failed: {error}")

            local_consumer.commit(message=message, asynchronous=False)
            print(f"Forwarded partition {message.partition()}, offset {message.offset()}")
    except KeyboardInterrupt:
        print("\nStopping the forwarder.")
    finally:
        local_consumer.close()
   

if __name__ == "__main__":
    main()
