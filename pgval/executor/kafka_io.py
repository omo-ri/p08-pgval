"""Live Kafka publication, read_committed observation and offset fences."""
import base64
import json
import threading
import time
from contextlib import ExitStack

from confluent_kafka import Consumer, IsolationLevel, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from .stand import wait_for


def line(file, value):
    file.write(json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n")
    file.flush()


def clocks():
    return {"unix_ns": time.time_ns(), "monotonic_ns": time.monotonic_ns()}


class Broker:
    def __init__(self, address, topics, out, group):
        self.out = out
        self.topics = topics
        config = {"bootstrap.servers": address, "client.id": group}
        self.admin = AdminClient(config)
        self.partitions = [TopicPartition(name, 0) for name in topics]
        self.producer = Producer({**config, "enable.idempotence": True, "acks": "all",
                                  "delivery.timeout.ms": 30000, "linger.ms": 1})
        self.consumer = Consumer({**config, "group.id": group, "enable.auto.commit": False,
                                  "enable.partition.eof": True, "isolation.level": "read_committed",
                                  "auto.offset.reset": "earliest", "fetch.wait.max.ms": 30})
        self.stop = threading.Event()
        self.failure = None
        self.eof = {}
        self.thread = None

    def start(self):
        metadata = self.admin.list_topics(timeout=15)
        for topic in self.topics:
            desc = metadata.topics.get(topic)
            if desc is None or desc.error or set(desc.partitions) != {0}:
                raise ValueError(f"Single-partition stand required for {topic}: {desc}")
        self.consumer.assign([TopicPartition(name, 0, 0) for name in self.topics])
        self.thread = threading.Thread(target=self.observe, name="read-committed")
        self.thread.start()

    def observe(self):
        try:
            with ExitStack() as stack:
                def file(name):
                    return stack.enter_context((self.out / name).open("x", encoding="utf-8", newline="\n"))
                records = file("records.jsonl")
                values = {topic: file(topic + ".jsonl") for topic in self.topics}
                while not self.stop.is_set():
                    msg = self.consumer.poll(0.10)
                    if msg is None:
                        continue
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            self.eof[msg.topic()] = msg.offset()
                            continue
                        raise KafkaException(msg.error())
                    observed = clocks()
                    kind, timestamp = msg.timestamp()
                    raw = msg.value()
                    try:
                        value = json.loads(raw)
                    except (ValueError, TypeError, UnicodeError):
                        value = None
                    row = {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(),
                           "broker_timestamp_ms": timestamp, "timestamp_type": kind, **observed,
                           "key": msg.key().decode("utf-8", errors="replace") if msg.key() is not None else None,
                           "value": value}
                    if value is None:
                        row["raw_base64"] = base64.b64encode(raw or b"").decode("ascii")
                    line(records, row)
                    # Invalid/tombstone values remain observable as null and fail schema validation.
                    line(values[msg.topic()], value)
        except Exception as error:
            self.failure = error

    def healthy(self):
        if self.failure:
            raise RuntimeError(f"Kafka observation failed: {self.failure}") from self.failure

    def publish(self, action, key_field, cancelled, deliveries):
        start = time.monotonic()
        errors = []
        ack_count = 0

        def callback(event_id, sent):
            def delivered(err, msg):
                nonlocal ack_count
                if err is not None:
                    errors.append(str(err))
                    return
                ack_count += 1
                line(deliveries, {"action_id": action["id"], "event_id": event_id, "sent": sent,
                                  "ack": clocks(), "partition": msg.partition(), "offset": msg.offset()})
            return delivered

        for index, event in enumerate(action["events"]):
            delay = start + index / action["rate_per_second"] - time.monotonic()
            if cancelled.wait(max(0, delay)):
                raise RuntimeError("Publication cancelled")
            self.healthy()
            if errors:
                raise RuntimeError(errors[0])
            self.producer.poll(0)
            self.producer.produce(action["topic"], key=json.dumps(event[key_field]).encode(),
                                  value=json.dumps(event, separators=(",", ":")).encode(),
                                  on_delivery=callback(event["id"], clocks()))
        remaining = self.producer.flush(35)
        if remaining or errors or ack_count != len(action["events"]):
            raise RuntimeError(f"Kafka delivery incomplete: {ack_count} acknowledged, {remaining} pending, {errors}")

    def offsets(self, isolation):
        requests = {p: OffsetSpec.latest() for p in self.partitions}
        futures = self.admin.list_offsets(requests, isolation_level=isolation, request_timeout=8)
        return {p.topic: response.result(10).offset for p, response in futures.items()}

    def drained(self, timeout):
        def snapshot():
            self.healthy()
            end = self.offsets(IsolationLevel.READ_UNCOMMITTED)
            stable = self.offsets(IsolationLevel.READ_COMMITTED)
            seen = self.eof.copy()
            if end == stable and all(seen.get(t, -1) >= offset for t, offset in end.items()):
                return {"log_end": end, "last_stable_offset": stable, "consumer_eof": seen,
                        "isolation_level": "read_committed", "partition": 0, **clocks()}
        return wait_for("committed, consumed partition ends", snapshot, timeout)

    def close(self):
        self.stop.set()
        if self.thread is not None:
            self.thread.join()
        self.consumer.close()
