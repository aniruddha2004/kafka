from datetime import timedelta

from quixstreams import Application
from quixstreams.dataframe.windows import Count
from quixstreams.models import TimestampType
from quixstreams.kafka.configuration import ConnectionConfig


connection = ConnectionConfig.from_librdkafka_dict({
    "bootstrap.servers": "localhost:9092,localhost:9094,localhost:9096",
})


def extract_event_time(
    value,
    headers,
    timestamp,
    timestamp_type,
):
    return value["timestamp"] * 1000


app = Application(
    broker_address=connection,
    consumer_group="window-test-processor",
    auto_offset_reset="earliest",
)


input_topic = app.topic(
    "window-test-events",
    value_deserializer="json",
    timestamp_extractor=extract_event_time,
)

output_topic = app.topic(
    "window-test-results",
    value_serializer="json",
)


sdf = app.dataframe(input_topic)

# sdf = (
#     sdf
#     .group_by("product_id")
#     .tumbling_window(
#         duration_ms=timedelta(seconds=5)
#     )
#     .agg(count=Count())
#     .final()
# )

sdf = (
    sdf
    .group_by("product_id")
    .tumbling_window(
        duration_ms=timedelta(seconds=5),
        grace_ms=5000,
    )
    .agg(count=Count())
    .final()
)

sdf.to_topic(output_topic)


if __name__ == "__main__":
    app.run()