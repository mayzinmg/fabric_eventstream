# Kafka Kitchen Queue

A hands-on streaming lab that uses simulated POS orders to learn Kafka and Microsoft Fabric. The goal is an interactive kitchen board with **Incoming**, **Preparing**, and **Ready** columns.

## What works today

- **Local Kafka:** `main.py` publishes sample orders to `pos.orders`. `consumer.py` reads the orders back.
- **Fabric:** `send_to_fabric.py` sends the same order JSON to a Kafka-compatible Fabric Eventstream custom endpoint. Eventstream routes it to `PosOrders` in Eventhouse. A KQL query confirmed that order `002` was stored.

These are two separate delivery paths. The Fabric producer connects directly to the Fabric endpoint. The local consumer connects to Docker Kafka.

## Set up on a Windows PC

Open PowerShell in the cloned repository. The lab was developed with Python 3.13.7.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install confluent-kafka python-dotenv fastapi uvicorn
```

Create a local `.env` beside `send_to_fabric.py`. Fill in the bootstrap server and full connection string from the **Kafka** tab of the published Fabric custom endpoint.

```dotenv
FABRIC_KAFKA_SERVER=<bootstrap server including port>
FABRIC_KAFKA_CONNECTION_STRING="<full connection string>"
```

The script also needs the Fabric topic from **Show sample code** for that endpoint. Check that its topic matches the one in your workspace. Keep `.env`, `.venv/`, and `__pycache__/` in `.gitignore`. Check that `git ls-files -- .env` returns nothing before committing.

## Run the local Kafka lab

Start Docker Desktop. On a new machine, create the broker and topic once.

```powershell
docker run -d --name kitchen-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.1.2
docker exec kitchen-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pos.orders --partitions 3 --replication-factor 1
```

If the container already exists and is stopped, run `docker start kitchen-kafka`. Use `127.0.0.1:9092` in both Windows Python scripts.

Run the consumer in one PowerShell window and the producer in another, both from the repository folder.

```powershell
.\.venv\Scripts\python.exe .\consumer.py
```

```powershell
.\.venv\Scripts\python.exe .\main.py
```

Use Ctrl+C to stop the consumer. A fresh consumer group with `auto.offset.reset=earliest` can read retained orders from the beginning. A group with committed offsets resumes from those offsets.

## Run the Fabric lab

Open [Microsoft Fabric](https://app.fabric.microsoft.com/) with access to your workspace. This path can run with Docker stopped.

```powershell
.\.venv\Scripts\python.exe .\send_to_fabric.py
```

Refresh **Data preview** in `pos-orders-stream`. Then open the KQL database that contains `PosOrders` and query the ID you sent.

```kusto
PosOrders
| where order_id == "002"
```

Count orders per store and event-time minute:

```kusto
PosOrders
| where event_type == "OrderPlaced"
| summarize OrderCount = count() by store_id, OrderMinute = bin(occurred_at, 1m)
| order by OrderMinute desc
```

## Kitchen board API checkpoint

Start the sample API from the repository folder.

```powershell
.\.venv\Scripts\python.exe -m uvicorn board_api:app
```

Open [GET /orders](http://127.0.0.1:8000/orders). The verified response contains order `001-8` with status `Incoming`. The endpoint currently serves a sample dictionary. The Kafka consumer maintains its own in-memory order list, keyed by `order_id`.

## Streaming exercises completed

- Compared one-minute tumbling buckets with overlapping two-minute hopping windows in KQL.
- Simulated window closure in `watermark_lab.py`. The three test watermarks produced counts of **2, 1, 1**.
- Ran two consumers in one Kafka group. After one stopped, the remaining consumer read from all three partitions.
- Verified that `consumer.py` collects incoming orders in memory and reports a unique-order count.

## Next milestones

1. Connect the Kafka consumer to the FastAPI order list and verify that fresh orders appear at `GET /orders`.
2. Build the **Incoming**, **Preparing**, and **Ready** columns and wire the status buttons to Kafka events keyed by `order_id`.
3. Verify that the board recovers the correct order status after a restart.
