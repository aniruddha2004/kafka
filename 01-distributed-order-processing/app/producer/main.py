import json
import time
from kafka import KafkaProducer

# Producer to produce records without the key
# producer = KafkaProducer(
#     bootstrap_servers=["localhost:9092"],
#     value_serializer=lambda value: json.dumps(value).encode("utf-8"),
# )

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)

# Test with 1 order
# order = {
#     "order_id": "ORD-PY-001",
#     "user_id": "USER-100",
#     "product": "laptop",
#     "amount": 75000,
# }

# future = producer.send("order-events", value=order)

# metadata = future.get(timeout=10)

# print(f"Order sent successfully!")
# print(f"Topic: {metadata.topic}")
# print(f"Partition: {metadata.partition}")
# print(f"Offset: {metadata.offset}")

# producer.flush()
# producer.close()

start = 14
stop = 20

try:
    for i in range(start, stop):
        order = {
            "order_id": f"ORD-REALTIME-{i:04d}",
            "user_id": f"USER-{100 + i}",
            "product": "laptop" if i % 3 == 0 else "phone",
            "amount": 75000 if i % 3 == 0 else 40000,
        }
        # Record without a key  
        # future = producer.send("order-events", value=order)

        future = producer.send(
            "keyed-orders",
            key=order["user_id"],
            value=order,
        )        
        metadata = future.get(timeout=10)

        print(
            f"Produced {order['order_id']} "
            f"→ partition={metadata.partition}, "
            f"offset={metadata.offset}"
        )

        time.sleep(1)

finally:
    producer.flush()
    producer.close()

