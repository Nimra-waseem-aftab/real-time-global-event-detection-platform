"""Kafka -> Spark Structured Streaming -> MongoDB + Parquet, with spike alerts.

Each micro-batch: deduplicate by id, upsert into MongoDB (so replays never
double-count), append a coalesced Parquet file, then recompute coverage
alerts from the last 25 h already in MongoDB.
"""
from datetime import datetime, timedelta

from pymongo import DESCENDING, MongoClient, ReplaceOne
from pyspark.sql import SparkSession, functions as F

from common import FMT, MONGO

spark = (SparkSession.builder.appName("worldintel-stream")
         .config("spark.sql.shuffle.partitions", "4")   # laptop-sized, not 200
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

SCHEMA = ("id string, time string, category string, severity string, "
          "goldstein double, articles int, tone double, location string, "
          "country string, lat double, lon double, url string, "
          "title string, domain string")
_indexed = False


def ensure_indexes(db):
    global _indexed
    if _indexed:
        return
    db.events.create_index([("time", DESCENDING)])
    db.events.create_index([("category", 1), ("time", DESCENDING)])
    db.articles.create_index([("time", DESCENDING)])
    db.topic_alerts.create_index([("time", DESCENDING)])
    _indexed = True


def alerts(db):
    """Alert when a category's last hour is >=50 events and >=1.5x its usual rate."""
    newest = db.events.find_one(sort=[("time", -1)])
    if not newest:
        return
    now = datetime.strptime(newest["time"], FMT)
    hour_ago, day_ago = [(now - timedelta(hours=h)).strftime(FMT) for h in (1, 25)]

    def counts(match):
        return {d["_id"]: d["n"] for d in db.events.aggregate(
            [{"$match": {"time": match}},
             {"$group": {"_id": "$category", "n": {"$sum": 1}}}])}

    oldest = db.events.find_one(sort=[("time", 1)])["time"]
    hours = min(24, (now - datetime.strptime(oldest, FMT)).total_seconds() / 3600 - 1)
    if hours < 6:
        return                      # not enough history to call anything a spike
    baseline = counts({"$gt": day_ago, "$lte": hour_ago})
    for topic, n in counts({"$gt": hour_ago}).items():
        avg = baseline.get(topic, 0) / hours
        if n >= 50 and n >= 1.5 * max(avg, 1):
            key = f"{topic}-{newest['time'][:10]}"
            db.topic_alerts.replace_one(
                {"_id": key},
                {"_id": key, "topic": topic, "count": n,
                 "baseline": round(avg, 1), "time": newest["time"]},
                upsert=True)


def save(batch, _batch_id):
    if batch.isEmpty():
        return
    batch.persist()
    try:
        db = MongoClient(MONGO).worldintel
        ensure_indexes(db)
        for name in ("events", "articles"):
            part = (batch.filter(F.col("topic") == name).drop("topic")
                    .dropDuplicates(["id"]))
            ops = [ReplaceOne({"_id": r["id"]},
                              {k: v for k, v in r.asDict().items() if v is not None},
                              upsert=True)
                   for r in part.toLocalIterator()]
            if ops:
                db[name].bulk_write(ops, ordered=False)
                part.coalesce(2).write.mode("append").parquet(f"output/stream/{name}")
        alerts(db)
    finally:
        batch.unpersist()


(spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "events,articles")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .option("maxOffsetsPerTrigger", 5000)      # small micro-batches: low-RAM laptops
    .load()
    .select("topic", F.from_json(F.col("value").cast("string"), SCHEMA).alias("d"))
    .select("topic", "d.*")
    .writeStream.foreachBatch(save)
    .option("checkpointLocation", "output/checkpoint")
    .trigger(processingTime="60 seconds")
    .start()
    .awaitTermination())
