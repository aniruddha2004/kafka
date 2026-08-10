import json
import time
from kafka import KafkaConsumer


consumer = KafkaConsumer(
    "user-events",
    bootstrap_servers=[
        "localhost:9092",
        "localhost:9094",
        "localhost:9096",
    ],
    group_id="raw-stream-consumers",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    key_deserializer=lambda key: key.decode("utf-8"),
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)

print("Raw stream consumer started...")

for message in consumer:
    event = message.value

    print(
        f"{event['event_id']} | "
        f"user={event['user_id']} | "
        f"event={event['event_type']} | "
        f"product={event['product_id']} | "
        f"partition={message.partition} | "
        f"offset={message.offset}"
    )

# WINDOW_SECONDS = 5

# purchase_counts = {}
# window_start = None

# print("Stream consumer started...")

# for message in consumer:
#     event = message.value

#     now = time.time()

#     # Start the first window when the first event arrives
#     if window_start is None:
#         window_start = now

#     # Only count purchase events
#     if event["event_type"] == "purchase":
#         product_id = event["product_id"]

#         purchase_counts[product_id] = (
#             purchase_counts.get(product_id, 0) + 1
#         )

#     if now - window_start >= WINDOW_SECONDS:
#         print("\n===== 5 SECOND WINDOW =====")

#         if purchase_counts:
#             for product, count in sorted(
#                 purchase_counts.items(),
#                 key=lambda item: item[1],
#                 reverse=True,
#             ):
#                 print(f"{product}: {count} purchases")
#         else:
#             print("No purchases")

#         print("============================\n")

#         # Start a fresh window
#         purchase_counts.clear()
#         window_start = now