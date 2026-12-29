from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
from threading import Event, Lock, Thread

from confluent_kafka import Producer
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from consumer import consume_order
from pathlib import Path
from fastapi.responses import FileResponse

orders = {}
order_lock=Lock()
producer = Producer({
    "bootstrap.servers": "127.0.0.1:9092",
    "broker.address.family": "v4",
})
@asynccontextmanager
async def lifespan(app:FastAPI):
    stop_event=Event()
    worker=Thread(target=consume_order,args=(orders,stop_event,order_lock))
    worker.start()
    try:
        yield
    finally:
        stop_event.set()
        worker.join()

app = FastAPI(lifespan=lifespan)
@app.get("/orders")
def get_order():
    with order_lock:
        return list(orders.values())

@app.get("/")
def kithen_board():
    return FileResponse(Path(__file__).with_name("board.html"))


@app.post("/orders/{order_id}/prepare", status_code=202)
def prepare_order(order_id: str):
    with order_lock:
        order = orders.get(order_id)
        if order is None:
            raise HTTPException(status_code=404, detail="Order not found")
        if order["status"] != "Incoming":
            raise HTTPException(status_code=409, detail="Order must be Incoming")

    event = {
        "event_type": "OrderPreparing",
        "order_id": order_id,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
    }

    delivery_results = []
    producer.produce(
        "pos.orders",
        key=order_id,
        value=json.dumps(event),
        on_delivery=lambda error, message: delivery_results.append(error),
    )
    producer.flush(10)

    if not delivery_results or delivery_results[0] is not None:
        raise HTTPException(status_code=503, detail="Kafka delivery not confirmed")

    return {"order_id": order_id, "event_type": "OrderPreparing"}

@app.post("/orders/{order_id}/complete", status_code=202)
def prepare_order(order_id: str):
    with order_lock:
        order = orders.get(order_id)
        if order is None:
            raise HTTPException(status_code=404, detail="Order not found")
        if order["status"] != "Preparing":
            raise HTTPException(status_code=409, detail="Order must be Preparing")

    event = {
        "event_type": "OrderCompleted",
        "order_id": order_id,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
    }

    delivery_results = []
    producer.produce(
        "pos.orders",
        key=order_id,
        value=json.dumps(event),
        on_delivery=lambda error, message: delivery_results.append(error),
    )
    producer.flush(10)

    if not delivery_results or delivery_results[0] is not None:
        raise HTTPException(status_code=503, detail="Kafka delivery not confirmed")

    return {"order_id": order_id, "event_type": "OrderCompleted"}