"""Historical module: HDFS -> Spark RDD -> DataFrame -> SQL -> Parquet.

Run inside the jupyter container:
    spark-submit --py-files app/common.py app/batch.py
"""
from pyspark.sql import SparkSession

from common import parse

spark = SparkSession.builder.appName("worldintel-batch").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# RDD: clean raw rows from HDFS and remove duplicate event ids.
rdd = (spark.sparkContext.textFile("hdfs://namenode:8020/raw/*.CSV")
       .map(lambda line: parse(line.split("\t")))
       .filter(bool)
       .map(lambda r: (r["id"], r))
       .reduceByKey(lambda a, b: a)
       .values())
df = spark.createDataFrame(rdd)             # DataFrame
df.cache()                                  # three SQL queries reuse it
df.createOrReplaceTempView("events")        # SQL

QUERIES = {
    "by_country": """SELECT country, COUNT(*) AS events, ROUND(AVG(tone), 2) AS tone
                     FROM events WHERE country <> ''
                     GROUP BY country ORDER BY events DESC""",
    "by_category": """SELECT category, COUNT(*) AS events,
                             SUM(CASE WHEN severity = 'Critical' THEN 1 ELSE 0 END) AS critical
                      FROM events GROUP BY category ORDER BY events DESC""",
    "by_hour": """SELECT SUBSTR(time, 1, 10) AS hour, category, COUNT(*) AS events
                  FROM events GROUP BY 1, 2 ORDER BY 1""",
}
for name, query in QUERIES.items():
    result = spark.sql(query)
    result.coalesce(1).write.mode("overwrite").parquet(f"output/batch/{name}")
    print(f"--- {name} ---")
    result.show(10)

df.unpersist()
spark.stop()
