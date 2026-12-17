#!/usr/bin/env python
# coding: utf-8

# ## MetroStreamProcessor
# 
# 
# 

# In[1]:


from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, TimestampType
)

# =========================================================
# SMART METRO - UNIFIED EVENT SCHEMA
# =========================================================

metro_event_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_time", TimestampType(), False),
    StructField("station_name", StringType(), False),
    StructField("line_name", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("device_type", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("train_id", StringType(), True),
    StructField("passenger_count", IntegerType(), True),
    StructField("severity", StringType(), True),
    StructField("status", StringType(), True)
])

print("SMART METRO EVENT SCHEMA READY")
print("=" * 50)

# Show the schema exactly as Spark understands it
empty_metro_df = spark.createDataFrame([], metro_event_schema)
empty_metro_df.printSchema()

print("=" * 50)
print("Spark is ready to process Metro Events.")


# In[64]:


import random
import uuid
from datetime import datetime

# ============================================================
# SMART CAIRO METRO SIMULATOR
# ============================================================

# Event types
EVENT_TYPES = [
    "PassengerEntry",
    "PassengerExit",
    "TicketPurchase",
    "CardRecharge",
    "TrainArrival",
    "TrainDeparture",
    "TrainDelay",
    "GateFailure",
    "TicketMachineFailure",
    "CameraOffline"
]

# ============================================================
# CORE METRO STATIONS
# Format: (Station Name, Line, Tier)
# Tier 1 = Very Busy
# Tier 2 = Busy
# Tier 3 = Medium
# Tier 4 = Lower Traffic
# ============================================================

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

# Station traffic weight
TIER_FACTOR = {
    1: 5.0,
    2: 3.0,
    3: 2.0,
    4: 1.0
}

# ============================================================
# TIME MODEL
# ============================================================

def get_time_factor(hour):
    if 7 <= hour < 10:
        return 3.0
    elif 10 <= hour < 16:
        return 1.5
    elif 16 <= hour < 20:
        return 3.2
    else:
        return 0.45


# ============================================================
# DAY MODEL
# Friday has lower demand
# ============================================================

def get_day_factor(current_time):
    if current_time.weekday() == 4:
        return 0.70
    return 1.0


# ============================================================
# PASSENGER GENERATION MODEL
# ============================================================

def generate_passenger_count(tier, current_time):
    base_rate = 8

    count = (
        base_rate
        * TIER_FACTOR[tier]
        * get_time_factor(current_time.hour)
        * get_day_factor(current_time)
        * random.uniform(0.8, 1.2)
    )

    return max(1, int(count))


# ============================================================
# EVENT GENERATOR
# ============================================================

def generate_event():

    now = datetime.now()

    station_name, line_name, tier = random.choice(STATIONS)

    # Event distribution:
    # 70% Passenger
    # 15% Train
    # 10% Ticket
    # 5% Failure
    category = random.choices(
        ["passenger", "train", "ticket", "failure"],
        weights=[70, 15, 10, 5],
        k=1
    )[0]

    # Default values
    event_type = "PassengerEntry"
    device_type = "Gate"
    device_id = f"GATE-{random.randint(1, 20):02d}"

    train_id = None
    passenger_count = 0

    severity = "Info"
    status = "Success"

    # --------------------------------------------------------
    # PASSENGER EVENT
    # --------------------------------------------------------

    if category == "passenger":

        event_type = random.choice([
            "PassengerEntry",
            "PassengerExit"
        ])

        device_type = "Gate"
        device_id = f"GATE-{random.randint(1, 20):02d}"

        passenger_count = generate_passenger_count(
            tier,
            now
        )

    # --------------------------------------------------------
    # TRAIN EVENT
    # --------------------------------------------------------

    elif category == "train":

        event_type = random.choice([
            "TrainArrival",
            "TrainDeparture",
            "TrainDelay"
        ])

        device_type = "TrainSensor"

        device_id = (
            f"TS-{random.randint(1, 8):02d}"
        )

        train_id = (
            f"{line_name.replace(' ', '')}"
            f"-T{random.randint(1, 30):03d}"
        )

        if event_type == "TrainDelay":
            severity = "High"
            status = "Delayed"

    # --------------------------------------------------------
    # TICKET EVENT
    # --------------------------------------------------------

    elif category == "ticket":

        event_type = random.choice([
            "TicketPurchase",
            "CardRecharge"
        ])

        device_type = "TicketMachine"

        device_id = (
            f"TM-{random.randint(1, 10):02d}"
        )

        passenger_count = random.randint(1, 5)

    # --------------------------------------------------------
    # FAILURE EVENT
    # --------------------------------------------------------

    else:

        event_type = random.choice([
            "GateFailure",
            "TicketMachineFailure",
            "CameraOffline"
        ])

        status = "Failure"

        if event_type == "GateFailure":

            device_type = "Gate"

            device_id = (
                f"GATE-{random.randint(1, 20):02d}"
            )

            severity = "High"

        elif event_type == "TicketMachineFailure":

            device_type = "TicketMachine"

            device_id = (
                f"TM-{random.randint(1, 10):02d}"
            )

            severity = "Medium"

        else:

            device_type = "Camera"

            device_id = (
                f"CAM-{random.randint(1, 15):02d}"
            )

            severity = "Medium"

    # ========================================================
    # RETURN FINAL EVENT
    # ========================================================

    return (
        str(uuid.uuid4()),
        now,
        station_name,
        line_name,
        event_type,
        device_type,
        device_id,
        train_id,
        passenger_count,
        severity,
        status
    )


# ============================================================
# SIMULATOR TEST
# ============================================================

events = [
    generate_event()
    for _ in range(1000)
]

print("=" * 60)
print("SMART METRO SIMULATOR")
print("=" * 60)

print("Generated events:", len(events))

print("\nFirst event:")
print(events[0])

print("\nFirst 5 events:")

for event in events[:5]:
    print(event)

print("=" * 60)
print("METRO SIMULATOR COMPLETED SUCCESSFULLY")
print("=" * 60)


# In[65]:


from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    TimestampType
)

metro_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_time", TimestampType(), False),
    StructField("station_name", StringType(), False),
    StructField("line_name", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("device_type", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("train_id", StringType(), True),
    StructField("passenger_count", IntegerType(), True),
    StructField("severity", StringType(), True),
    StructField("status", StringType(), True)
])

metro_df = spark.createDataFrame(
    events,
    schema=metro_schema
)

print("SPARK DATAFRAME CREATED SUCCESSFULLY")
print("Total events:", metro_df.count())

metro_df.printSchema()

metro_df.show(
    10,
    truncate=False
)


# In[66]:


from pyspark.sql.functions import col

# Keep the original count for the data-quality report
raw_count = metro_df.count()

# Clean the metro events
clean_metro_df = (
    metro_df

    # Remove duplicate events
    .dropDuplicates(["event_id"])

    # Critical fields must exist
    .dropna(subset=[
        "event_id",
        "event_time",
        "station_name",
        "line_name",
        "event_type"
    ])

    # Passenger count cannot be negative
    .filter(
        (col("passenger_count").isNull()) |
        (col("passenger_count") >= 0)
    )
)

clean_count = clean_metro_df.count()
rejected_count = raw_count - clean_count

print("DATA QUALITY CHECK COMPLETED")
print("=" * 45)
print("Raw events     :", raw_count)
print("Clean events   :", clean_count)
print("Rejected events:", rejected_count)
print("=" * 45)

clean_metro_df.show(10, truncate=False)


# In[67]:


from pyspark.sql.functions import sum as spark_sum, col

passenger_flow_df = (
    clean_metro_df
    .filter(
        col("event_type").isin(
            "PassengerEntry",
            "PassengerExit"
        )
    )
    .groupBy(
        "station_name",
        "line_name"
    )
    .agg(
        spark_sum("passenger_count").alias("total_passengers")
    )
    .orderBy(
        col("total_passengers").desc()
    )
)

print("PASSENGER FLOW ANALYSIS")
print("=" * 50)

passenger_flow_df.show(
    20,
    truncate=False
)


# In[68]:


from pyspark.sql.functions import col, count

failure_types = [
    "GateFailure",
    "TicketMachineFailure",
    "CameraOffline"
]

station_failures_df = (
    clean_metro_df
    .filter(col("event_type").isin(*failure_types))
    .groupBy("station_name", "line_name")
    .agg(
        count("*").alias("total_failures")
    )
    .orderBy(
        col("total_failures").desc(),
        col("station_name").asc()
    )
)

print("STATION FAILURE ANALYSIS")
print("=" * 50)

station_failures_df.show(
    20,
    truncate=False
)


# In[69]:


from pyspark.sql.functions import (
    col,
    when,
    sum as spark_sum,
    greatest,
    lit
)

# Give each operational problem a penalty weight
health_events_df = clean_metro_df.withColumn(
    "health_penalty",
    when(col("event_type") == "GateFailure", 8)
    .when(col("event_type") == "TicketMachineFailure", 5)
    .when(col("event_type") == "CameraOffline", 4)
    .when(col("event_type") == "TrainDelay", 6)
    .otherwise(0)
)

# Calculate total penalty for each station
station_health_df = (
    health_events_df
    .groupBy("station_name", "line_name")
    .agg(
        spark_sum("health_penalty").alias("total_penalty")
    )
    .withColumn(
        "station_health_score",
        greatest(
            lit(0),
            lit(100) - col("total_penalty")
        )
    )
    .orderBy(
        col("station_health_score").asc()
    )
)

print("STATION HEALTH SCORE")
print("=" * 55)

station_health_df.show(
    20,
    truncate=False
)


# In[70]:


from pyspark.sql.functions import (
    col,
    when,
    count,
    sum as spark_sum,
    round as spark_round,
    greatest,
    lit
)

# Improved Station Health Score
# Uses issue rate instead of unlimited accumulated penalties.

health_events_v2_df = clean_metro_df.withColumn(
    "issue_weight",
    when(col("event_type") == "GateFailure", 4.0)
    .when(col("event_type") == "TicketMachineFailure", 3.0)
    .when(col("event_type") == "CameraOffline", 2.0)
    .when(col("event_type") == "TrainDelay", 3.0)
    .otherwise(0.0)
)

station_health_v2_df = (
    health_events_v2_df
    .groupBy("station_name", "line_name")
    .agg(
        count("*").alias("total_events"),
        spark_sum("issue_weight").alias("weighted_issues")
    )
    .withColumn(
        "issue_rate",
        (col("weighted_issues") / col("total_events")) * 100
    )
    .withColumn(
        "station_health_score",
        greatest(
            lit(0.0),
            lit(100.0) - col("issue_rate")
        )
    )
    .withColumn(
        "issue_rate",
        spark_round(col("issue_rate"), 2)
    )
    .withColumn(
        "station_health_score",
        spark_round(col("station_health_score"), 2)
    )
    .orderBy(col("station_health_score").asc())
)

print("IMPROVED STATION HEALTH SCORE")
print("=" * 65)

station_health_v2_df.show(20, truncate=False)


# In[72]:


from pyspark.sql.functions import (
    col,
    when,
    count,
    sum as spark_sum,
    round as spark_round,
    greatest,
    least,
    lit
)

# ============================================================
# STATION HEALTH SCORE V3
# ============================================================

health_v3_df = (
    clean_metro_df

    # Mark operational problems
    .withColumn(
        "is_issue",
        when(
            col("event_type").isin(
                "GateFailure",
                "TicketMachineFailure",
                "CameraOffline",
                "TrainDelay"
            ),
            1
        ).otherwise(0)
    )

    # Extra impact according to problem severity
    .withColumn(
        "severity_weight",
        when(col("severity") == "Critical", 1.00)
        .when(col("severity") == "High", 0.75)
        .when(col("severity") == "Medium", 0.50)
        .when(col("severity") == "Low", 0.25)
        .otherwise(0.0)
    )

    # Aggregate per station
    .groupBy("station_name", "line_name")
    .agg(
        count("*").alias("total_events"),
        spark_sum("is_issue").alias("issue_count"),
        spark_sum("severity_weight").alias("severity_points")
    )

    # Actual percentage of problematic events
    .withColumn(
        "issue_rate",
        (col("issue_count") / col("total_events")) * 100
    )

    # Keep severity impact controlled
    .withColumn(
        "severity_penalty",
        least(
            lit(10.0),
            (col("severity_points") / col("total_events")) * 20
        )
    )

    # Final health score
    .withColumn(
        "station_health_score",
        greatest(
            lit(0.0),
            lit(100.0)
            - col("issue_rate")
            - col("severity_penalty")
        )
    )

    # Make output dashboard-friendly
    .withColumn(
        "issue_rate",
        spark_round(col("issue_rate"), 2)
    )
    .withColumn(
        "severity_penalty",
        spark_round(col("severity_penalty"), 2)
    )
    .withColumn(
        "station_health_score",
        spark_round(col("station_health_score"), 2)
    )

    .orderBy(col("station_health_score").asc())
)

print("STATION HEALTH SCORE V3")
print("=" * 80)

health_v3_df.show(20, truncate=False)


# In[73]:


from pyspark.sql.functions import avg, round as spark_round

# ============================================================
# NETWORK HEALTH SCORE
# ============================================================

network_health_df = (
    health_v3_df
    .agg(
        spark_round(
            avg("station_health_score"),
            2
        ).alias("network_health_score")
    )
)

network_health_score = (
    network_health_df
    .collect()[0]["network_health_score"]
)

print("=" * 60)
print("METRO NETWORK HEALTH")
print("=" * 60)

print(
    f"Network Health Score: "
    f"{network_health_score}%"
)

print("=" * 60)


# In[74]:


from pyspark.sql.functions import (
    col,
    max as spark_max,
    when,
    round as spark_round
)

# ============================================================
# STATION CONGESTION LEVEL
# ============================================================

# Highest passenger movement in the current batch
max_passengers = (
    passenger_flow_df
    .agg(spark_max("total_passengers").alias("max_passengers"))
    .collect()[0]["max_passengers"]
)

congestion_df = (
    passenger_flow_df

    # Relative traffic percentage
    .withColumn(
        "traffic_ratio",
        (col("total_passengers") / max_passengers) * 100
    )

    # Congestion classification
    .withColumn(
        "congestion_level",
        when(col("traffic_ratio") >= 80, "Critical")
        .when(col("traffic_ratio") >= 60, "High")
        .when(col("traffic_ratio") >= 35, "Medium")
        .otherwise("Low")
    )

    .withColumn(
        "traffic_ratio",
        spark_round(col("traffic_ratio"), 2)
    )

    .orderBy(col("total_passengers").desc())
)

print("STATION CONGESTION ANALYSIS")
print("=" * 70)

congestion_df.show(20, truncate=False)


# In[75]:


from pyspark.sql.functions import col, lit

# ============================================================
# SMART METRO ALERT ENGINE
# ============================================================

# 1. Congestion alerts
congestion_alerts_df = (
    congestion_df
    .filter(
        col("congestion_level").isin("High", "Critical")
    )
    .select(
        "station_name",
        "line_name",
        col("congestion_level").alias("severity")
    )
    .withColumn(
        "alert_type",
        lit("Congestion")
    )
)

# 2. Train delay alerts
train_delay_alerts_df = (
    clean_metro_df
    .filter(
        col("event_type") == "TrainDelay"
    )
    .select(
        "station_name",
        "line_name",
        "severity"
    )
    .withColumn(
        "alert_type",
        lit("TrainDelay")
    )
)

# 3. Equipment failure alerts
device_alerts_df = (
    clean_metro_df
    .filter(
        col("event_type").isin(
            "GateFailure",
            "TicketMachineFailure",
            "CameraOffline"
        )
    )
    .select(
        "station_name",
        "line_name",
        "severity"
    )
    .withColumn(
        "alert_type",
        lit("DeviceFailure")
    )
)

# Combine all alerts
alerts_df = (
    congestion_alerts_df
    .unionByName(train_delay_alerts_df)
    .unionByName(device_alerts_df)
)

print("SMART METRO ALERT ENGINE")
print("=" * 60)
print("Total Alerts:", alerts_df.count())

alerts_df.groupBy(
    "alert_type",
    "severity"
).count().orderBy(
    "alert_type",
    "severity"
).show(truncate=False)

print("TOP ALERTS")
alerts_df.show(20, truncate=False)


# In[76]:


mssparkutils.fs.ls("abfss://synapsefs@metroanalyticsdl.dfs.core.windows.net/")


# In[77]:


processed_path = (
    "abfss://synapsefs@metroanalyticsdl.dfs.core.windows.net/"
    "processed/metro_events"
)

clean_metro_df.write \
    .mode("overwrite") \
    .parquet(processed_path)

print("PROCESSED METRO DATA SAVED SUCCESSFULLY")
print("Path:", processed_path)
print("Records saved:", clean_metro_df.count())


# In[78]:


passenger_flow_path = (
    "abfss://synapsefs@metroanalyticsdl.dfs.core.windows.net/"
    "analytics/passenger_flow"
)

passenger_flow_df.write \
    .mode("overwrite") \
    .parquet(passenger_flow_path)

print("PASSENGER FLOW SAVED SUCCESSFULLY")
print("Path:", passenger_flow_path)
print("Records saved:", passenger_flow_df.count())


# In[79]:


station_health_path = (
    "abfss://synapsefs@metroanalyticsdl.dfs.core.windows.net/"
    "analytics/station_health"
)

health_v3_df.write \
    .mode("overwrite") \
    .parquet(station_health_path)

print("STATION HEALTH V3 SAVED SUCCESSFULLY")
print("Path:", station_health_path)
print("Records saved:", health_v3_df.count())


# In[80]:


from pyspark.sql import Row
from datetime import datetime

network_health_path = (
    "abfss://synapsefs@metroanalyticsdl.dfs.core.windows.net/"
    "analytics/network_health"
)

network_health_output_df = spark.createDataFrame([
    Row(
        record_time=datetime.now(),
        network_health_score=float(network_health_score)
    )
])

network_health_output_df.write \
    .mode("overwrite") \
    .parquet(network_health_path)

print("NETWORK HEALTH SAVED SUCCESSFULLY")
print("Path:", network_health_path)
print("Network Health Score:", network_health_score)


# In[81]:


congestion_path = (
    "abfss://synapsefs@metroanalyticsdl.dfs.core.windows.net/"
    "analytics/congestion"
)

congestion_df.write \
    .mode("overwrite") \
    .parquet(congestion_path)

print("CONGESTION ANALYTICS SAVED SUCCESSFULLY")
print("Path:", congestion_path)
print("Records saved:", congestion_df.count())


# In[82]:


alerts_path = (
    "abfss://synapsefs@metroanalyticsdl.dfs.core.windows.net/"
    "analytics/alerts"
)

alerts_df.write \
    .mode("overwrite") \
    .parquet(alerts_path)

print("ALERTS SAVED SUCCESSFULLY")
print("Path:", alerts_path)
print("Records saved:", alerts_df.count())


# In[3]:


from azure.eventhub import EventHubConsumerClient

print("AZURE EVENT HUB SDK READY IN SYNAPSE")


# In[4]:


from azure.eventhub import EventHubConsumerClient

print("Event Hub Consumer SDK Ready")
print("Target Event Hub: metro-events")
print("Next: Secure connection test")


# In[2]:


from notebookutils import mssparkutils

secret = mssparkutils.credentials.getSecret(
    "metrokeyvault2026",
    "MetroEventHubListenConnection",
    "MetroKeyVaultLS"
)

print("KEY VAULT ACCESS SUCCESSFUL")


# In[3]:


from azure.eventhub import EventHubConsumerClient
from notebookutils import mssparkutils

print("STREAMING DEPENDENCIES READY")


# In[6]:


from azure.eventhub import EventHubConsumerClient
from notebookutils import mssparkutils

print("STREAMING DEPENDENCIES READY")


# In[7]:


import json
import threading
from azure.eventhub import EventHubConsumerClient
from notebookutils import mssparkutils

connection = mssparkutils.credentials.getSecret(
    "metrokeyvault2026",
    "MetroEventHubListenConnection",
    "MetroKeyVaultLS"
)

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
            pass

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

print("STARTING METRO EVENT READ", flush=True)

reader = threading.Thread(target=read_events, daemon=True)
reader.start()
reader.join(timeout=15)

consumer.close()
reader.join(timeout=5)

print("EVENTS RECEIVED:", len(received))

if received:
    realtime_df = spark.createDataFrame(received)

    print("SPARK DATAFRAME CREATED")
    realtime_df.show(5, truncate=False)

if errors:
    print("READ ERROR:", errors[0])

print("METRO READ TEST FINISHED")


# In[8]:


from pyspark.sql.functions import (
    col, to_timestamp, current_timestamp
)

# Convert received events into Spark DataFrame
stream_batch_df = spark.createDataFrame(received)

# Clean and validate events
clean_stream_df = (
    stream_batch_df
    .dropDuplicates(["event_id"])
    .dropna(subset=[
        "event_id",
        "event_time",
        "station_name",
        "line_name",
        "event_type"
    ])
    .filter(col("passenger_count") >= 0)
    .withColumn(
        "event_time",
        to_timestamp("event_time")
    )
    .withColumn(
        "processed_at",
        current_timestamp()
    )
)

# Save this test batch separately
stream_path = (
    "abfss://synapsefs@metroanalyticsdl.dfs.core.windows.net/"
    "processed/eventhub_test"
)

clean_stream_df.write \
    .mode("overwrite") \
    .parquet(stream_path)

print("EVENT HUB DATA PROCESSED AND SAVED")
print("Records:", clean_stream_df.count())
print("Path:", stream_path)

clean_stream_df.show(5, truncate=False)


# In[11]:


import json
import threading
import time
import uuid
from datetime import datetime, timezone

from azure.eventhub import EventHubConsumerClient
from notebookutils import mssparkutils
from pyspark.sql.functions import col, current_timestamp, to_timestamp

# =====================================================
# SMART METRO - EVENT HUB MICRO-BATCH PROCESSOR V2
# =====================================================

connection = mssparkutils.credentials.getSecret(
    "metrokeyvault2026",
    "MetroEventHubListenConnection",
    "MetroKeyVaultLS"
)

output_root = (
    "abfss://synapsefs@metroanalyticsdl.dfs.core.windows.net/"
    "processed/realtime_events"
)

received = []
errors = []
lock = threading.Lock()

consumer = EventHubConsumerClient.from_connection_string(
    conn_str=connection,
    consumer_group="$Default",
    eventhub_name="metro-events",
    retry_total=0
)

def on_event(context, event):
    if event is None:
        return

    try:
        record = json.loads(event.body_as_str())

        with lock:
            if len(received) < 600:
                received.append(record)

    except (json.JSONDecodeError, UnicodeDecodeError):
        pass

def receive_worker():
    try:
        consumer.receive(
            on_event=on_event,
            partition_id="0",
            starting_position="-1",
            max_wait_time=3
        )
    except Exception as exc:
        errors.append(
            f"{type(exc).__name__}: {str(exc)[:200]}"
        )

print("SMART METRO MICRO-BATCH V2 STARTED", flush=True)

worker = threading.Thread(
    target=receive_worker,
    daemon=True
)

worker.start()

# Wait up to 20 seconds for available events
deadline = time.monotonic() + 20

while time.monotonic() < deadline:
    with lock:
        count_received = len(received)

    if count_received >= 600:
        break

    time.sleep(1)

consumer.close()
worker.join(timeout=5)

with lock:
    batch = received[:]

print("EVENTS RECEIVED:", len(batch))

if batch:

    # Convert received JSON records to Spark DataFrame
    df = spark.createDataFrame(batch)

    # Clean data
    clean_df = (
        df.dropDuplicates(["event_id"])
        .dropna(subset=[
            "event_id",
            "event_time",
            "station_name",
            "line_name",
            "event_type"
        ])
        .filter(col("passenger_count") >= 0)
        .withColumn(
            "event_time",
            to_timestamp("event_time")
        )
        .withColumn(
            "processed_at",
            current_timestamp()
        )
    )

    processed_count = clean_df.count()

    if processed_count > 0:

        batch_path = (
            f"{output_root}/"
            f"batch_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_"
            f"{uuid.uuid4().hex[:8]}"
        )

        clean_df.write.mode("errorifexists").parquet(batch_path)

        print("DATA SAVED SUCCESSFULLY")
        print("PROCESSED EVENTS:", processed_count)
        print("STORAGE PATH:", batch_path)

else:
    print("NO EVENTS AVAILABLE IN RETENTION WINDOW")

if errors:
    print("RECEIVER ERROR:", errors[0])

print("MICRO-BATCH V2 COMPLETED")

