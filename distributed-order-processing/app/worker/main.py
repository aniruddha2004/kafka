import json
from kafka import KafkaConsumer
from processor import process_order


consumer = KafkaConsumer(
    "keyed-orders",
    bootstrap_servers=["localhost:9092"],
    group_id="keyed-orders",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)


print("Order worker started...")

for message in consumer:
    order = message.value

    print(
        f"Received order: "
        f"{order['order_id']} | "
        f"user={order['user_id']} | "
        f"product={order['product']} | "
        f"amount={order['amount']} | "
        f"partition={message.partition} | "
        f"offset={message.offset}"
    )

    process_order(order)

    consumer.commit()