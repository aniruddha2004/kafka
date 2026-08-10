import json
import random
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


EVENT_TYPES = [
    "product_view",
    "add_to_cart",
    "purchase",
    "search",
]

PRODUCTS = [
    "PROD-101",
    "PROD-102",
    "PROD-103",
    "PROD-104",
    "PROD-105",
]


event_id = 1

try:
    while True:
        user_id = f"USER-{random.randint(1, 100)}"
        event_type = random.choice(EVENT_TYPES)
        product_id = random.choice(PRODUCTS)

        event = {
            "event_id": f"EVT-{event_id:06d}",
            "user_id": user_id,
            "event_type": event_type,
            "product_id": product_id,
            "timestamp": int(time.time()),
        }

        future = producer.send(
            "user-events",
            key=user_id,
            value=event,
        )

        metadata = future.get()

        print(
            f"{event['event_id']} | "
            f"user={user_id} | "
            f"event={event_type} | "
            f"product={product_id} | "
            f"partition={metadata.partition} | "
            f"offset={metadata.offset}"
        )

        event_id += 1

        time.sleep(0.1)

except KeyboardInterrupt:
    print("\nStopping producer...")

finally:
    producer.flush()
    producer.close()