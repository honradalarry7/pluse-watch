"""Kafka stream worker: raw-events -> enrich/dedup -> batched model scoring -> scored-events.

Run multiple replicas; Kafka's consumer group spreads partitions across them.
Failed scoring batches are retried with exponential backoff, then sent to a DLQ topic.
"""
import hashlib
import json
import logging
import os
import re
import time
from collections import OrderedDict

import requests
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
from prometheus_client import Counter, Gauge, Histogram, start_http_server

BROKERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
MODEL_URL = os.getenv("MODEL_URL", "http://localhost:8000/predict")
IN_TOPIC, OUT_TOPIC, DLQ_TOPIC = "raw-events", "scored-events", "scored-events-dlq"
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "32"))
BATCH_WAIT_MS = int(os.getenv("BATCH_WAIT_MS", "200"))
DEDUP_WINDOW_S = int(os.getenv("DEDUP_WINDOW_S", "20"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("processor")

PROCESSED = Counter("processor_events_total", "Events processed", ["outcome"])
E2E = Histogram("processor_end_to_end_seconds", "Ingest-to-scored latency",
                buckets=(.05, .1, .25, .5, .75, 1, 2, 5))
BATCH = Histogram("processor_batch_size", "Scoring batch size", buckets=(1, 4, 8, 16, 32, 64))
LAG = Gauge("processor_last_batch_ms", "Model call duration of last batch")

URGENCY = re.compile(r"\b(breaking|now|urgent|help|injured|trapped|evacuat\w*|stay safe|!!!)\b", re.I)
SPACES = re.compile(r"\s+")


class Deduper:
    """Drops exact re-posts of the same normalized text seen within a time window."""

    def __init__(self, window_s, max_size=50_000):
        self.window_s, self.max_size, self.seen = window_s, max_size, OrderedDict()

    def is_dup(self, text, now):
        key = hashlib.sha1(SPACES.sub(" ", text.lower()).strip().encode()).hexdigest()
        while self.seen and next(iter(self.seen.values())) < now - self.window_s:
            self.seen.popitem(last=False)
        if key in self.seen:
            return True
        self.seen[key] = now
        if len(self.seen) > self.max_size:
            self.seen.popitem(last=False)
        return False


def enrich(evt):
    text = evt.get("text", "")
    evt["features"] = {
        "hashtags": re.findall(r"#\w+", text),
        "urgency_hits": len(URGENCY.findall(text)),
        "length": len(text),
    }
    return evt


def score(batch):
    payload = {"items": [{"id": e["id"], "text": e["text"]} for e in batch]}
    for attempt in range(4):
        try:
            r = requests.post(MODEL_URL, json=payload, timeout=5)
            r.raise_for_status()
            body = r.json()
            LAG.set(body["latency_ms"])
            return {res["id"]: res for res in body["results"]}
        except requests.RequestException as exc:
            wait = 0.25 * 2 ** attempt
            log.warning("model call failed (%s), retry in %.2fs", exc, wait)
            time.sleep(wait)
    return None


def connect():
    while True:
        try:
            consumer = KafkaConsumer(IN_TOPIC, bootstrap_servers=BROKERS, group_id="stream-processor",
                                     enable_auto_commit=False, auto_offset_reset="latest",
                                     value_deserializer=lambda v: json.loads(v.decode()))
            producer = KafkaProducer(bootstrap_servers=BROKERS, linger_ms=20, acks=1,
                                     key_serializer=lambda k: k.encode(),
                                     value_serializer=lambda v: json.dumps(v).encode())
            return consumer, producer
        except NoBrokersAvailable:
            log.info("waiting for Kafka at %s ...", BROKERS)
            time.sleep(3)


def main():
    start_http_server(8001)
    consumer, producer = connect()
    dedup = Deduper(DEDUP_WINDOW_S)
    log.info("processor started: %s -> %s", IN_TOPIC, OUT_TOPIC)
    while True:
        polled = consumer.poll(timeout_ms=BATCH_WAIT_MS, max_records=BATCH_SIZE)
        now = time.time()
        batch = []
        for records in polled.values():
            for rec in records:
                if dedup.is_dup(rec.value.get("text", ""), now):
                    PROCESSED.labels("duplicate").inc()
                    continue
                batch.append(enrich(rec.value))
        if not batch:
            if polled:
                consumer.commit()
            continue
        BATCH.observe(len(batch))
        scores = score(batch)
        for evt in batch:
            if scores is None or evt["id"] not in scores:
                producer.send(DLQ_TOPIC, key=evt["id"], value=evt)
                PROCESSED.labels("dlq").inc()
                continue
            evt["prediction"] = scores[evt["id"]]
            evt["scored_at"] = int(time.time() * 1000)
            if "ingested_at" in evt:
                E2E.observe(max(0, evt["scored_at"] - evt["ingested_at"]) / 1000)
            producer.send(OUT_TOPIC, key=evt.get("city", evt["id"]), value=evt)
            PROCESSED.labels("scored").inc()
        producer.flush()
        consumer.commit()  # at-least-once: commit only after downstream write


if __name__ == "__main__":
    main()
