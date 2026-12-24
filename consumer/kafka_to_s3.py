import json
import os
from io import BytesIO
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata


load_dotenv(Path(__file__).resolve().parent / ".env")

TOPICS = (
    "banking_server_reload.Banking.dbo.customers",
    "banking_server_reload.Banking.dbo.accounts",
    "banking_server_reload.Banking.dbo.transactions",
)

PARQUET_SCHEMA = pa.schema(
    [
        ("topic", pa.string()),
        ("table", pa.string()),
        ("partition", pa.int64()),
        ("offset", pa.int64()),
        ("kafka_timestamp_ms", pa.int64()),
        ("key_json", pa.string()),
        ("operation", pa.string()),
        ("source_json", pa.string()),
        ("before_json", pa.string()),
        ("after_json", pa.string()),
        ("event_json", pa.string()),
    ]
)


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"{name} must be set in consumer/.env.")
    return value


def json_text(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        try:
            value = json.loads(value.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return value.decode("utf-8", errors="replace")
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, default=str)


def normalize_event(message: object) -> dict[str, object] | None:
    event = message.value
    if event is None:
        return None
    if not isinstance(event, dict):
        raise ValueError(f"Expected a JSON object in Kafka topic {message.topic}.")

    # Kafka Connect may emit either a schemaless Debezium event or a schema/payload wrapper.
    payload = event.get("payload", event)
    if not isinstance(payload, dict):
        raise ValueError(f"Expected a Debezium event payload in topic {message.topic}.")

    return {
        "topic": message.topic,
        "table": message.topic.rsplit(".", 1)[-1],
        "partition": message.partition,
        "offset": message.offset,
        "kafka_timestamp_ms": message.timestamp,
        "key_json": json_text(message.key),
        "operation": payload.get("op"),
        "source_json": json_text(payload.get("source")),
        "before_json": json_text(payload.get("before")),
        "after_json": json_text(payload.get("after")),
        "event_json": json_text(event),
    }


def upload_batch(
    s3_client: object,
    bucket: str,
    prefix: str,
    topic: str,
    partition: int,
    records: list[dict[str, object]],
) -> None:
    if not records:
        return

    buffer = BytesIO()
    table_data = pa.Table.from_pylist(records, schema=PARQUET_SCHEMA)
    pq.write_table(table_data, buffer)
    table = topic.rsplit(".", 1)[-1]
    base_prefix = f"{prefix.strip('/')}/" if prefix.strip("/") else ""
    key = f"{base_prefix}{table}/part-{partition}-{records[0]['offset']}-{records[-1]['offset']}.parquet"
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=buffer.getvalue(),
        ContentType="application/vnd.apache.parquet",
    )
    print(f"Uploaded {len(records)} events to s3://{bucket}/{key}")


def upload_full_batches(
    consumer: KafkaConsumer,
    s3_client: object,
    bucket: str,
    prefix: str,
    buffers: dict[object, list[dict[str, object]]],
    batch_size: int,
) -> None:
    for topic_partition, records in buffers.items():
        while len(records) >= batch_size:
            batch = records[:batch_size]
            upload_batch(
                s3_client,
                bucket,
                prefix,
                topic_partition.topic,
                topic_partition.partition,
                batch,
            )
            consumer.commit(
                {
                    topic_partition: OffsetAndMetadata(
                        offset=int(batch[-1]["offset"]) + 1,
                        metadata="",
                    )
                }
            )
            del records[:batch_size]


def main() -> None:
    bootstrap_servers = required_env("KAFKA_BOOTSTRAP")
    group_id = required_env("KAFKA_GROUP")
    bucket = required_env("S3_BUCKET")
    if bucket.startswith("replace-with-"):
        raise ValueError("Replace the S3_BUCKET placeholder in consumer/.env with your bucket name.")
    region = os.getenv("AWS_REGION", "us-east-1").strip()
    prefix = os.getenv("S3_PREFIX", "").strip().strip("/")
    batch_size = int(os.getenv("BATCH_SIZE", "50"))

    if batch_size < 1:
        raise ValueError("BATCH_SIZE must be a positive integer.")

    profile = os.getenv("AWS_PROFILE", "").strip()
    if profile:
        session = boto3.Session(profile_name=profile)
    else:
        os.environ.pop("AWS_PROFILE", None)
        session = boto3.Session()
    s3_client = session.client("s3", region_name=region)
    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id=group_id,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )

    buffers: dict[object, list[dict[str, object]]] = {}
    print(f"Consuming {', '.join(TOPICS)} and writing Parquet batches to S3.")

    try:
        while True:
            polled = consumer.poll(timeout_ms=1000, max_records=500)
            for topic_partition, messages in polled.items():
                records = buffers.setdefault(topic_partition, [])
                for message in messages:
                    record = normalize_event(message)
                    if record is not None:
                        records.append(record)
                    elif not records:
                        consumer.commit(
                            {
                                topic_partition: OffsetAndMetadata(
                                    offset=message.offset + 1,
                                    metadata="",
                                )
                            }
                        )

            upload_full_batches(
                consumer,
                s3_client,
                bucket,
                prefix,
                buffers,
                batch_size,
            )
    except KeyboardInterrupt:
        print(
            "Stopping consumer. Incomplete batches remain uncommitted and will be "
            "replayed when the consumer starts again."
        )
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
