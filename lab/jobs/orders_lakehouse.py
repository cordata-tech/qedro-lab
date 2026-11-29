"""ACME's lakehouse: the day's orders into Iceberg tables, through the REST catalog.

Run by the DAG's `orders_lakehouse` task with Spark 4.1 and openlineage-spark
(qedro-lab#8). It reads the orders CSV `load_raw` wrote, writes `acme.orders` and
reads that into `acme.orders_daily`, so one table is read into the other, as on
Databricks. Both are Iceberg tables in the lab's S3, named by the catalog.

The listener sends its events through the Java client, which does not read
openlineage.yml, so its transports are set here to the same destinations: the
directory, S3, Kafka and Marquez. The Java client has no Azure transport, and its GCS
transport no endpoint setting, so neither Azurite nor the GCS emulator receives these
events; `lab check` compares those two sources without them.

The parent is the task's run, passed by the DAG as OPENLINEAGE_PARENT_ID, so the chain
runs from the DAG run through the task to the Spark application.
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

#: The Spark application's name, which every job it sends starts with; `lab check`
#: picks the job's events out by it.
APP = "acme_orders_lakehouse"
ORDERS = "/warehouse/raw/orders.csv"
#: Where the directory transport appends; counted before and after the run.
EVENTS = "/events/directory/spark.jsonl"


def _parent(variable: str) -> tuple[str, str, str] | None:
    """`namespace/job/run` from the provider's macro, or None outside Airflow."""
    value = os.environ.get(variable, "")
    parts = value.rsplit("/", 2)
    return (parts[0], parts[1], parts[2]) if len(parts) == 3 else None


def _lineage(builder: SparkSession.Builder) -> SparkSession.Builder:
    conf = {
        "spark.extraListeners": "io.openlineage.spark.agent.OpenLineageSparkListener",
        "spark.openlineage.namespace": "acme",
        "spark.openlineage.transport.type": "composite",
        # As openlineage.yml: a destination that refuses an event fails the run.
        "spark.openlineage.transport.continueOnFailure": "false",
        "spark.openlineage.transport.transports.directory.type": "file",
        "spark.openlineage.transport.transports.directory.location": (
            "/events/directory/spark.jsonl"
        ),
        "spark.openlineage.transport.transports.s3.type": "s3",
        "spark.openlineage.transport.transports.s3.endpoint": "http://s3:5000",
        "spark.openlineage.transport.transports.s3.bucketName": "openlineage",
        "spark.openlineage.transport.transports.s3.fileNamePrefix": "events/spark/",
        "spark.openlineage.transport.transports.kafka.type": "kafka",
        "spark.openlineage.transport.transports.kafka.topicName": "openlineage.events",
        "spark.openlineage.transport.transports.kafka.properties.bootstrap.servers": ("kafka:9092"),
        "spark.openlineage.transport.transports.kafka.properties.key.serializer": (
            "org.apache.kafka.common.serialization.StringSerializer"
        ),
        "spark.openlineage.transport.transports.kafka.properties.value.serializer": (
            "org.apache.kafka.common.serialization.StringSerializer"
        ),
        "spark.openlineage.transport.transports.marquez.type": "http",
        "spark.openlineage.transport.transports.marquez.url": "http://marquez:5000",
        # As openlineage.yml's 120s: Marquez under emulation is slow to accept.
        "spark.openlineage.transport.transports.marquez.timeoutInMillis": "120000",
    }
    for prefix, variable in (
        ("parent", "OPENLINEAGE_PARENT_ID"),
        ("rootParent", "OPENLINEAGE_ROOT_PARENT_ID"),
    ):
        if parent := _parent(variable):
            namespace, job, run = parent
            conf[f"spark.openlineage.{prefix}JobNamespace"] = namespace
            conf[f"spark.openlineage.{prefix}JobName"] = job
            conf[f"spark.openlineage.{prefix}RunId"] = run
    for key, value in conf.items():
        builder = builder.config(key, value)
    return builder


def _lines(path: str) -> int:
    try:
        with open(path, encoding="utf-8") as f:
            return sum(1 for _ in f)
    except FileNotFoundError:
        return 0


def main() -> None:
    before = _lines(EVENTS)
    builder = (
        SparkSession.builder.appName(APP)
        .master("local[2]")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "rest")
        .config("spark.sql.catalog.lake.uri", "http://iceberg-rest:8181")
        .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lake.s3.endpoint", "http://s3:5000")
        .config("spark.sql.catalog.lake.s3.path-style-access", "true")
    )
    # No spark.jars: the image puts the jars in pyspark's own jars directory, so the
    # listener and Iceberg share one class loader, as Spark's warning asks.
    spark = _lineage(builder).getOrCreate()

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.acme")
    orders = spark.read.option("header", True).csv(ORDERS)
    orders.writeTo("lake.acme.orders").createOrReplace()
    daily = (
        spark.table("lake.acme.orders")
        .groupBy("ordered_on")
        .agg(
            F.count("*").alias("orders"),
            F.sum(F.col("amount_eur").cast("decimal(12,2)")).alias("revenue_eur"),
        )
    )
    daily.writeTo("lake.acme.orders_daily").createOrReplace()
    spark.stop()
    # The listener logs a transport it cannot build and carries on, so a run can
    # succeed and send nothing; that is a failure here, with Spark's log above it.
    if _lines(EVENTS) == before:
        raise SystemExit(f"openlineage-spark sent no events to {EVENTS}")


if __name__ == "__main__":
    main()
