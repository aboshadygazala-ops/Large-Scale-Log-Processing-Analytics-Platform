import os
import json
import threading
from azure.eventhub import EventHubConsumerClient

connection = os.environ.get("METRO_EVENTHUB_LISTEN_CONNECTION")

if not connection:
    raise RuntimeError("Listen connection missing")

received = []
errors = []

consumer = EventHubConsumerClient.from_connection_string(
    conn_str=connection,
    consumer_group="$Default",
    eventhub_name="metro-events",
    retry_total=0
)

def on_event(context, event):
    if event is not None and len(received) < 5:
        try:
            received.append(json.loads(event.body_as_str()))
        except json.JSONDecodeError:
            print("Invalid JSON skipped")

def read_events():
    try:
        consumer.receive(
            on_event=on_event,
            partition_id="0",
            starting_position="-1",
            max_wait_time=3
        )
    except Exception as error:
        errors.append(str(error)[:200])

print("STARTING METRO READER", flush=True)

thread = threading.Thread(target=read_events, daemon=True)
thread.start()
thread.join(timeout=15)

consumer.close()
thread.join(timeout=5)

print("EVENTS RECEIVED:", len(received))

for event in received[:5]:
    print(json.dumps(event, indent=2))

if errors:
    print("ERROR:", errors[0])

print("METRO READER FINISHED")