"""GDELT -> Kafka producer.

First cycle backfills BACKFILL_HOURS (default 26 h) of 15-minute event files
so spike detection has a baseline; later cycles only fetch the newest files
(each URL is remembered, so nothing is downloaded or sent twice per run).
Headlines come from the DOC API, paced to its ~1 request / 5 s limit.
Downstream deduplication (Spark dropDuplicates + Mongo upsert by id) makes
restarts safe even though the backfill replays.
"""
import json
import os
import time

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from common import fetch_headlines, parse, read_zip, recent_files

BACKFILL_FILES = int(os.getenv("BACKFILL_HOURS", "26")) * 4
CYCLE_SECONDS = int(os.getenv("CYCLE_SECONDS", "600"))


def connect():
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                value_serializer=lambda v: json.dumps(v).encode(),
                key_serializer=lambda k: k.encode(),
                compression_type="gzip",   # events are repetitive JSON: ~5x smaller
                linger_ms=200,             # batch briefly instead of sending per record
                acks=1,
            )
        except Exception:
            print("waiting for Kafka…", flush=True)
            time.sleep(5)


def ensure_topics():
    """Create both topics up front.

    Spark's streaming source subscribes to `events,articles` and fails with
    UnknownTopicOrPartitionException if a topic does not exist yet -- which
    happens for `articles` whenever the headline API returns nothing (e.g.
    rate-limited) before the first article is ever sent.
    """
    admin = KafkaAdminClient(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
    try:
        admin.create_topics([NewTopic("events", 1, 1), NewTopic("articles", 1, 1)])
        print("kafka topics ready: events, articles", flush=True)
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def main():
    producer, seen, count = connect(), set(), BACKFILL_FILES
    ensure_topics()
    while True:
        sent = 0
        try:
            for url in recent_files(count):
                if url in seen:
                    continue
                try:
                    for line in read_zip(url).splitlines():
                        rec = parse(line.split("\t"))
                        if rec:
                            producer.send("events", rec, key=rec["id"])
                            sent += 1
                    seen.add(url)
                except Exception as e:      # e.g. file listed but not uploaded yet
                    print("event file skipped:", e, flush=True)
            count = 8                       # later cycles: newest 2 h, deduped by `seen`
        except Exception as e:
            print("events failed:", e, flush=True)

        headlines = fetch_headlines(max_records=150)
        for article in headlines:
            producer.send("articles", article, key=article["id"])
        producer.flush()
        print(f"cycle complete: {sent} events, {len(headlines)} headlines", flush=True)
        time.sleep(CYCLE_SECONDS)


if __name__ == "__main__":
    main()
