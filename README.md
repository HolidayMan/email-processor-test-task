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
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)
producer.send(
    "email.processing.input",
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
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "email.processing.summary",
    "email.processing.classification",
    bootstrap_servers="localhost:9092",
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
