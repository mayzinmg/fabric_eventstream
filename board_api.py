from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI()
orders = {
    "001-8": {
        "order_id": "001-8",
        "store_id": "S001",
        "items": ["Item1", "Item2"],
        "status": "Incoming",
    }
}

@app.get("/orders")
def get_orders():
    return list(orders.values())