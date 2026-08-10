import json
import time

from kafka import KafkaProducer


producer = KafkaProducer(
    bootstrap_servers=[
        "localhost:9092",
        "localhost:9094",
        "localhost:9096",
    ],
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)


BASE_TIME = int(time.time())


# events = [
#     {
#         "event_id": "TEST-1",
#         "event_type": "purchase",
#         "product_id": "PROD-TEST",
#         "timestamp": BASE_TIME,
#     },
#     {
#         "event_id": "TEST-2",
#         "event_type": "purchase",
#         "product_id": "PROD-TEST",
#         "timestamp": BASE_TIME + 1,
#     },
#     {
#         "event_id": "TEST-3",
#         "event_type": "purchase",
#         "product_id": "PROD-TEST",
#         "timestamp": BASE_TIME + 3,
#     },
#     {
#         "event_id": "TEST-4",
#         "event_type": "purchase",
#         "product_id": "PROD-TEST",
#         "timestamp": BASE_TIME + 6,
#     }
# ]

events = [
    {
        "event_id": "TEST-5",
        "event_type": "purchase",
        "product_id": "PROD-TEST",
        "timestamp": 1786338983,
    }
]


for event in events:
    producer.send(
        "window-test-events",
        key=event["product_id"],
        value=event,
    )

    print(
        f"Produced {event['event_id']} "
        f"event_time={event['timestamp']}"
    )


producer.flush()