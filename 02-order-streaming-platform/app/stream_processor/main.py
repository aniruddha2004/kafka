from datetime import timedelta

from quixstreams import Application
from quixstreams.kafka.configuration import ConnectionConfig
from quixstreams.dataframe.windows import Count

connection = ConnectionConfig.from_librdkafka_dict({
    "bootstrap.servers": "localhost:9092,localhost:9094,localhost:9096",
})

app = Application(
    broker_address=connection,
    consumer_group="purchase-window-processor",
    auto_offset_reset="earliest",
)

def extract_event_time(value, headers, timestamp, timestamp_type):
    return value["timestamp"] * 1000

input_topic = app.topic(
    "user-events",
    value_deserializer="json",
    timestamp_extractor=extract_event_time,
)

purchase_counts_topic = app.topic(
    "purchase-counts",
    value_serializer="json",
)

user_activity_topic = app.topic(
    "user-activity",
    value_serializer="json",
)

popular_products_topic = app.topic(
    "popular-products",
    value_serializer="json",
)


sdf = app.dataframe(input_topic)

# -------------------------------------------------
# BRANCH 1: PURCHASE COUNTS
# -------------------------------------------------

purchase_sdf = sdf.filter(
    lambda event: event["event_type"] == "purchase"
)

purchase_sdf = purchase_sdf.group_by(
    "product_id",
    name="purchase_count_by_product",
)

purchase_sdf = (
    purchase_sdf
    .tumbling_window(
        duration_ms=timedelta(seconds=5),
        grace_ms=30000,
    )
    .agg(count=Count())
    .final()
)

purchase_sdf.to_topic(purchase_counts_topic)


# -------------------------------------------------
# BRANCH 2: USER ACTIVITY
# -------------------------------------------------

activity_sdf = sdf.group_by(
    "user_id",
    name="user_activity_by_user",
)

activity_sdf = (
    activity_sdf
    .tumbling_window(
        duration_ms=timedelta(seconds=5),
        grace_ms=30000,
    )
    .agg(count=Count())
    .final()
)

activity_sdf.to_topic(user_activity_topic)


# -------------------------------------------------
# BRANCH 3: POPULAR PRODUCT
# -------------------------------------------------

popular_sdf = sdf.group_by(
    "product_id",
    name="product_activity_by_product",
)

popular_sdf = (
    popular_sdf
    .tumbling_window(
        duration_ms=timedelta(seconds=5),
        grace_ms=30000,
    )
    .agg(count=Count())
    .final()
)

popular_sdf.to_topic(popular_products_topic)


if __name__ == "__main__":
    app.run()