import os
import json
import time
import uuid
import random
from datetime import datetime, timezone
from azure.eventhub import EventHubProducerClient, EventData

CONNECTION = os.environ.get("METRO_EVENTHUB_CONNECTION")
EVENT_HUB = "metro-events"

if not CONNECTION:
    raise RuntimeError("Event Hub connection is missing")

STATIONS = [
    ("Sadat", "Line 1", 1),
    ("Attaba", "Line 2", 1),
    ("Al Shohadaa", "Line 1", 1),
    ("Nasser", "Line 1", 1),
    ("Cairo University", "Line 2", 1),
    ("Adly Mansour", "Line 3", 1),
    ("Maadi", "Line 1", 2),
    ("Giza", "Line 2", 2),
    ("Abbassia", "Line 3", 2),
    ("Helwan", "Line 1", 4)
]

TIER_FACTOR = {1: 5, 2: 3, 3: 2, 4: 1}

def generate_event():
    now = datetime.now(timezone.utc)
    station, line, tier = random.choice(STATIONS)

    category = random.choices(
        ["passenger", "train", "ticket", "failure"],
        weights=[70, 15, 10, 5],
        k=1
    )[0]

    hour = now.hour
    time_factor = (
        3.0 if 7 <= hour < 10 else
        3.2 if 16 <= hour < 20 else
        1.5 if 10 <= hour < 16 else 0.45
    )

    day_factor = 0.7 if now.weekday() == 4 else 1.0

    event_type = "PassengerEntry"
    device_type = "Gate"
    device_id = f"GATE-{random.randint(1, 20):02d}"
    train_id = None
    passenger_count = 0
    severity = "Info"
    status = "Success"

    if category == "passenger":
        event_type = random.choice(
            ["PassengerEntry", "PassengerExit"]
        )
        passenger_count = max(
            1,
            int(
                8 * TIER_FACTOR[tier]
                * time_factor * day_factor
                * random.uniform(0.8, 1.2)
            )
        )

    elif category == "train":
        event_type = random.choice(
            ["TrainArrival", "TrainDeparture", "TrainDelay"]
        )
        device_type = "TrainSensor"
        device_id = f"TS-{random.randint(1, 8):02d}"
        train_id = (
            f"{line.replace(' ', '')}-"
            f"T{random.randint(1, 30):03d}"
        )
        if event_type == "TrainDelay":
            severity = "High"
            status = "Delayed"

    elif category == "ticket":
        event_type = random.choice(
            ["TicketPurchase", "CardRecharge"]
        )
        device_type = "TicketMachine"
        device_id = f"TM-{random.randint(1, 10):02d}"
        passenger_count = random.randint(1, 5)

    else:
        event_type = random.choice(
            ["GateFailure", "TicketMachineFailure", "CameraOffline"]
        )
        status = "Failure"

        if event_type == "GateFailure":
            device_type = "Gate"
            device_id = f"GATE-{random.randint(1, 20):02d}"
            severity = "High"
        elif event_type == "TicketMachineFailure":
            device_type = "TicketMachine"
            device_id = f"TM-{random.randint(1, 10):02d}"
            severity = "Medium"
        else:
            device_type = "Camera"
            device_id = f"CAM-{random.randint(1, 15):02d}"
            severity = "Medium"

    return {
        "event_id": str(uuid.uuid4()),
        "event_time": now.isoformat(),
        "station_name": station,
        "line_name": line,
        "event_type": event_type,
        "device_type": device_type,
        "device_id": device_id,
        "train_id": train_id,
        "passenger_count": passenger_count,
        "severity": severity,
        "status": status
    }


print("SMART METRO REAL-TIME SIMULATOR STARTING")

total_sent = 0

with EventHubProducerClient.from_connection_string(
    conn_str=CONNECTION,
    eventhub_name=EVENT_HUB
) as producer:

    for second in range(60):
        batch = producer.create_batch()

        for _ in range(10):
            event = generate_event()
            batch.add(EventData(json.dumps(event)))

        producer.send_batch(batch)
        total_sent += 10

        print(f"Second {second + 1}: Total sent = {total_sent}")
        time.sleep(1)

print("SIMULATION COMPLETED")
print("TOTAL EVENTS SENT:", total_sent)