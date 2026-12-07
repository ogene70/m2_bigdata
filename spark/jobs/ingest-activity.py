"""Ingestion streaming des evenements ActivityWatch vers Iceberg.

Lit les fichiers Parquet produits par Redpanda Connect (bucket ``activity``)
et les fusionne dans la table Iceberg ``analytics.activity``. Le MERGE est
idempotent : un meme (hostname, event_id) n'est jamais duplique.
"""

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window

spark = (
    SparkSession.builder.appName("activity-iceberg-ingest")
    .config("spark.cores.max", "2")
    .config("spark.executor.cores", "1")
    .config("spark.executor.instances", "1")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .getOrCreate()
)

spark.conf.set("spark.sql.streaming.fileSource.list.as-recursive", "true")
spark.conf.set("spark.sql.streaming.fileSource.maxFileAgeMs", str(1577847600000))

spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.analytics")

spark.sql(
    """
    CREATE TABLE IF NOT EXISTS iceberg.analytics.activity (
        timestamp timestamp,
        hostname string,
        source string,
        event_id int,
        duration double,
        app string,
        title_hash string,
        title_preview string,
        afk_status string
    ) USING iceberg
    """
)

try:
    spark.sql("ALTER TABLE iceberg.analytics.activity ADD PARTITION FIELD days(`timestamp`)")
except Exception:
    pass

schema = StructType(
    [
        StructField("timestamp", TimestampType(), True),
        StructField("hostname", StringType(), True),
        StructField("source", StringType(), True),
        StructField("event_id", IntegerType(), True),
        StructField("duration", DoubleType(), True),
        StructField("app", StringType(), True),
        StructField("title_hash", StringType(), True),
        StructField("title_preview", StringType(), True),
        StructField("afk_status", StringType(), True),
    ]
)

stream = (
    spark.readStream.format("parquet")
    .schema(schema)
    .option("pathGlobFilter", "*.parquet")
    .option("maxFilesPerTrigger", 100)
    .option("maxFileAgeMs", 1577847600000)
    .load("s3a://activity/*/*/*/")
)


def upsert_to_iceberg(batch_df, batch_id):
    deduped = (
        batch_df.withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("hostname", "event_id").orderBy(F.col("timestamp").desc())
            ),
        )
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    session = batch_df.sparkSession
    session.conf.set("spark.sql.shuffle.partitions", "4")
    session.conf.set("spark.sql.adaptive.enabled", "true")
    deduped.createOrReplaceTempView("activity_stage")
    session.sql(
        """
        MERGE INTO iceberg.analytics.activity AS t
        USING activity_stage AS s
        ON  t.hostname = s.hostname
        AND t.event_id = s.event_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


query = (
    stream.writeStream.foreachBatch(upsert_to_iceberg)
    .option("checkpointLocation", "s3a://warehouse/_checkpoints/activity-ingest")
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
