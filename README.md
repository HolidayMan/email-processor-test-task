# Email Processing Test

## Install

```bash
uv sync --dev
```

## Run infrastructure

```bash
uv run python run_infra.py
```

`run_infra.py` starts PostgreSQL and Kafka with Testcontainers, applies `init.sql`, creates the required topics, and prints the effective connection values. Keep it running while the service works.

Use the exact `KAFKA_BOOTSTRAP_SERVERS` printed by `run_infra.py`. If you restart the script, the mapped Kafka port changes, and using an old port will cause `NoBrokersAvailable`.

## Blob data

Repository includes extra manual-test bodies in `blobs/emails/`.

## Run the service

```bash
uv run python main.py
```

## Send a Kafka message

```bash
uv run python - <<'PY'
import json
import os
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)
producer.send(
    os.environ.get("KAFKA_INPUT_TOPIC", "email.processing.input"),
    value={
        "recipients": ["finance@example.com"],
        "subject": "Quarterly report",
        "body_path": "emails/report.txt",
    },
)
producer.flush()
producer.close()
PY
```

## Consume result topics

```bash
uv run python - <<'PY'
import json
import os
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    os.environ.get("KAFKA_SUMMARY_TOPIC", "email.processing.summary"),
    os.environ.get("KAFKA_CLASSIFICATION_TOPIC", "email.processing.classification"),
    bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    group_id="manual-result-reader",
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)

try:
    for message in consumer:
        key = message.key.decode("utf-8") if message.key else None
        print(f"{message.topic} key={key} value={message.value}")
finally:
    consumer.close()
PY
```

## Run tests

```bash
uv run pytest
```

Integration tests use Testcontainers and require a working Docker daemon.
.
