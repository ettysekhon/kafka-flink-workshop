import json
import math
from time import time

import pandas as pd
from kafka import KafkaProducer

url = "https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2025-10.parquet"
columns = [
    "lpep_pickup_datetime",
    "lpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "passenger_count",
    "trip_distance",
    "tip_amount",
    "total_amount",
]

df = pd.read_parquet(url, columns=columns)
print(f"Loaded {len(df)} rows")


def json_serializer(data):
    return json.dumps(data).encode("utf-8")


producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=json_serializer,
)

t0 = time()

for _, row in df.iterrows():
    msg = row.to_dict()
    msg["lpep_pickup_datetime"] = str(msg["lpep_pickup_datetime"])
    msg["lpep_dropoff_datetime"] = str(msg["lpep_dropoff_datetime"])
    msg = {
        k: (None if isinstance(v, float) and math.isnan(v) else v)
        for k, v in msg.items()
    }
    producer.send("green-trips", value=msg)

producer.flush()

t1 = time()
print(f"Sent {len(df)} rows, took {(t1 - t0):.2f} seconds")
