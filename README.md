# Kafka Kitchen Queue

Kafka Kitchen Queue is a hands-on streaming lab built around simulated point-of-sale orders. Staff move orders through **Incoming → Preparing → Completed** on a FastAPI kitchen board. A customer display shows orders being prepared and orders ready for pickup. Microsoft Fabric Eventhouse stores the same lifecycle events for analysis.

```mermaid
flowchart TD
    POS["POS simulator"] --> Kafka["Local Kafka · pos.orders"]
    Board["Kitchen board · FastAPI"] -->|Status events| Kafka
    Kafka -->|Replay and live events| Board
    Kafka --> Forwarder["Python forwarder"]
    Forwarder --> Stream["Fabric Eventstream"]
    Stream --> House["Eventhouse · PosOrders"]
```

## Prerequisites

- Python 3.13, PowerShell, and Docker Desktop. The lab used Python 3.13.7 and Apache Kafka 4.1.2.
- A Fabric workspace with a published Eventstream custom endpoint and an Eventhouse destination mapped to `PosOrders`.
- The local restart-replay changes in `consumer.py` and the `forward_to_fabric.py` script.

## Run the local board

From the repository root, create the environment and install the dependencies:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install confluent-kafka python-dotenv fastapi uvicorn
```

Start Docker Desktop. For a new broker, run the following commands and wait for Kafka to start before creating the topic:

```powershell
docker run -d --name kitchen-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.1.2
docker exec kitchen-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pos.orders --partitions 3 --replication-factor 1
```

For an existing stopped broker, run `docker start kitchen-kafka`. Keep using the same container for the restart exercise so the test uses its retained events.

Start the API from the repository root:

```powershell
.\.venv\Scripts\python.exe -m uvicorn board_api:app
```

Open the [kitchen board](http://127.0.0.1:8000/). If you need sample orders, run the producer in another terminal:

```powershell
.\.venv\Scripts\python.exe main.py
```

Choose an incoming order, click **Start preparing**, then **Mark completed**. The board moves the card after its consumer applies the event. The customer's order ID appears under **Ready for pickup**.

To test recovery, note that ID, stop and restart Uvicorn with Kafka still running, and keep the sample producer stopped. The same completed order should return after replay catches up.

## Forward events to Fabric

Create a local `.env` using the connection details from the published Eventstream custom endpoint:

```dotenv
FABRIC_KAFKA_SERVER=<bootstrap server including port>
FABRIC_KAFKA_CONNECTION_STRING="<full connection string>"
```

Set the destination topic in `forward_to_fabric.py` to the topic shown in the endpoint's Kafka sample code. Keep `.env` out of Git. Start the forwarder in a separate terminal:

```powershell
.\.venv\Scripts\python.exe forward_to_fabric.py
```

A new `fabric-forwarder` group reads retained events. On subsequent runs, it resumes from its committed offsets. In the Eventhouse KQL query window, replace the example ID with one from the board:

```kusto
PosOrders
| where order_id == "001-3"
| project occurred_at, order_id, event_type
| order by occurred_at asc
```

Look for `OrderPlaced`, `OrderPreparing`, and `OrderCompleted`. The forwarder's delivery log confirms publication to the endpoint. This query confirms ingestion into Eventhouse.

## Query current order status

This query returns one row per order ID. The furthest recorded stage wins, so a later duplicate placement cannot move a completed order back to Incoming.

```kusto
PosOrders
| where isnotempty(order_id)
    and event_type in ("OrderPlaced", "OrderPreparing", "OrderCompleted")
| summarize
    PlacedAt = maxif(occurred_at, event_type == "OrderPlaced"),
    PreparingAt = maxif(occurred_at, event_type == "OrderPreparing"),
    CompletedAt = maxif(occurred_at, event_type == "OrderCompleted")
    by order_id
| extend CurrentStatus = case(
    isnotnull(CompletedAt), "Completed",
    isnotnull(PreparingAt), "Preparing",
    "Incoming")
| extend LastTransitionAt = coalesce(CompletedAt, PreparingAt, PlacedAt)
| project order_id, CurrentStatus, LastTransitionAt, PlacedAt, PreparingAt, CompletedAt
| order by LastTransitionAt desc, order_id asc
```

Compare an order in the query results with the board. The lab assumes each `order_id` identifies one order for its full lifecycle.

## Project files

| File | Purpose |
| --- | --- |
| `main.py` | Publishes sample orders to local Kafka |
| `board_api.py` and `board.html` | Serve the board and submit status transitions |
| `consumer.py` | Reads Kafka and rebuilds the board state |
| `forward_to_fabric.py` | Forwards local Kafka events to Fabric and commits offsets after delivery |
| `send_to_fabric.py` | Sends a sample directly to Fabric to test the endpoint |
| `watermark_lab.py` | Demonstrates event-time watermarks and window closure |

The board uses one Uvicorn worker and rebuilds in-memory state from Kafka's retained events. The forwarder can deliver duplicates if it stops after publishing and before committing. The sample producer reuses order IDs, so use a fresh ID when demonstrating a new lifecycle against existing data.
