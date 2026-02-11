"""PyFlink streaming pipeline for ecommerce anomaly detection.

The job consumes JSON events from Kafka, assigns event-time timestamps with
watermarks, applies a 1-minute tumbling window per user, and emits anomaly
alerts when click count exceeds a configurable threshold.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Iterable, Tuple

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Duration
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.datastream.window import Time, TumblingEventTimeWindows

from pipeline_utils import is_anomaly, normalize_event, parse_raw_event

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce-events")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "efrei-anomaly-detector")
ANOMALY_THRESHOLD = int(os.getenv("ANOMALY_THRESHOLD", "50"))
WINDOW_SIZE_MINUTES = int(os.getenv("WINDOW_SIZE_MINUTES", "1"))
MAX_OUT_OF_ORDERNESS_SECONDS = int(os.getenv("MAX_OUT_OF_ORDERNESS_SECONDS", "5"))
PIPELINE_PARALLELISM = int(os.getenv("PIPELINE_PARALLELISM", "1"))
KAFKA_CONNECTOR_JAR = os.getenv(
    "KAFKA_CONNECTOR_JAR",
    "https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/1.17.2/flink-connector-kafka-1.17.2.jar",
)

EVENT_TYPE_INFO = Types.TUPLE([Types.LONG(), Types.STRING(), Types.LONG(), Types.LONG()])


def format_utc_ms(epoch_ms: int) -> str:
    """Convert epoch milliseconds to readable UTC timestamp."""
    return datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc).isoformat()


def parse_and_normalize(raw_message: str) -> Iterable[Tuple[int, str, int, int]]:
    """Turn a raw Kafka string payload into a typed event tuple."""
    raw_event = parse_raw_event(raw_message)
    if raw_event is None:
        return []

    normalized = normalize_event(raw_event)
    if normalized is None:
        return []

    return [
        (
            normalized["user_id"],
            normalized["event"],
            normalized["timestamp_ms"],
            normalized["product_id"],
        )
    ]


class EventTimestampAssigner(TimestampAssigner):
    """Reads event-time timestamp from tuple index 2 (epoch milliseconds)."""

    def extract_timestamp(self, value: Tuple[int, str, int, int], record_timestamp: int) -> int:
        del record_timestamp
        return int(value[2])


class AnomalyWindowFunction(ProcessWindowFunction):
    """Emits anomaly lines for windows with click count above threshold."""

    def process(
        self,
        key: int,
        context: ProcessWindowFunction.Context,
        elements: Iterable[Tuple[int, str, int, int]],
    ) -> Iterable[str]:
        count = 0
        for _ in elements:
            count += 1

        if not is_anomaly(count, ANOMALY_THRESHOLD):
            return []

        window_start = int(context.window().start)
        window_end = int(context.window().end)
        anomaly_line = (
            f"[ANOMALY] user_id={key} clicks={count} "
            f"window_start={format_utc_ms(window_start)} "
            f"window_end={format_utc_ms(window_end)} "
            f"threshold={ANOMALY_THRESHOLD}"
        )
        return [anomaly_line]


def build_pipeline() -> StreamExecutionEnvironment:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(PIPELINE_PARALLELISM)
    env.add_jars(KAFKA_CONNECTOR_JAR)

    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
        .set_topics(KAFKA_TOPIC)
        .set_group_id(KAFKA_CONSUMER_GROUP)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    raw_events = env.from_source(
        source=kafka_source,
        watermark_strategy=WatermarkStrategy.no_watermarks(),
        source_name="kafka-ecommerce-source",
    )

    parsed_events = raw_events.flat_map(parse_and_normalize, output_type=EVENT_TYPE_INFO)

    watermark_strategy = (
        WatermarkStrategy.for_bounded_out_of_orderness(
            Duration.of_seconds(MAX_OUT_OF_ORDERNESS_SECONDS)
        ).with_timestamp_assigner(EventTimestampAssigner())
    )

    click_events = (
        parsed_events.assign_timestamps_and_watermarks(watermark_strategy)
        .filter(lambda e: e[1] == "click")
    )

    anomalies = (
        click_events.key_by(lambda e: e[0], key_type=Types.LONG())
        .window(TumblingEventTimeWindows.of(Time.minutes(WINDOW_SIZE_MINUTES)))
        .process(AnomalyWindowFunction(), output_type=Types.STRING())
    )

    anomalies.print()
    return env


def main() -> None:
    env = build_pipeline()
    env.execute("efrei-ecommerce-anomaly-detection")


if __name__ == "__main__":
    main()
