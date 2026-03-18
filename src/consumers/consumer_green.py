"""Question 3: Count trips with trip_distance > 5.0."""

import json

from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "green-trips",
    bootstrap_servers=["localhost:9092"],
    auto_offset_reset="earliest",
    group_id="green-trips-group",
    consumer_timeout_ms=10000,
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

count_over_5 = 0
total = 0

print("Reading all messages from green-trips...")

for message in consumer:
    trip = message.value
    total += 1
    if trip.get("trip_distance", 0) > 5.0:
        count_over_5 += 1
    if total % 10000 == 0:
        print(f"  processed {total} messages, {count_over_5} with distance > 5...")

print(f"\nTotal messages: {total}")
print(f"Trips with trip_distance > 5.0: {count_over_5}")
