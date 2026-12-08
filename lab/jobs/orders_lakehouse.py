"""ACME's lakehouse: the day's orders into Iceberg tables, through the REST catalog.

Run by the DAG's `orders_lakehouse` task with Spark 4.1 and openlineage-spark
(qedro-lab#8). It reads the orders CSV `load_raw` wrote, adds the day's new orders to
`acme.orders` and rebuilds `acme.orders_daily` from that table, so one table is read
into the other, as on Databricks. Both are Iceberg tables in the lab's S3, named by
the catalog.

`acme.orders` is kept incrementally, created once and given each day's new orders by
a `MERGE`, so that an erasure from it is a `DELETE` Iceberg records as one (#10).
Rebuilt from the CSV every day, as it was before, an erasure would only be a row
left out, which Iceberg records as a replace that deletes nothing, and qedro would
find no instant in the metadata. The scenario's `iceberg` lines erase a customer:
`delete` on one day, a `DELETE` of their orders, which Iceberg's default
copy-on-write commits as an `overwrite` snapshot whose summary counts the rows; and
`expire` on a later one, `expire_snapshots` on both tables of everything older than
the `DELETE`'s commit, after which neither keeps a snapshot from before it and
`acme.orders` still keeps the `DELETE`'s own, which dates the erasure. A customer
erased is never added back, although the generator keeps giving them orders. The DAG
passes those lines as ERASED, DELETE and EXPIRE, as it does the `delta` lines for the
customers job.

After the day's writes the job exports each table's metadata as the REST catalog
serves it (`GET /v1/namespaces/acme/tables/<table>`, the response's `metadata`) to
/events/iceberg-metadata/<date>/acme.<table>.metadata.json, for
`qedro erasure --table-metadata` (cordata-tech/qedro#75, #91), which matches each file
to its table by `location`.

The listener sends its events through the Java client, which cannot read
openlineage.yml, so its transports are in openlineage-spark.yml beside it, named by
OPENLINEAGE_CONFIG before Spark starts: the directory, S3, Kafka and Marquez. That
file says why it is a file. The Java client has no Azure transport, and its GCS
transport no endpoint setting, so neither Azurite nor the GCS emulator receives these
events; `lab check` compares those two sources without them.

The parent is the task's run, passed by the DAG as OPENLINEAGE_PARENT_ID, so the chain
runs from the DAG run through the task to the Spark application.
"""

from __future__ import annotations

import json
import os
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

#: The Spark application's name, which every job it sends starts with; `lab check`
#: picks the job's events out by it.
APP = "acme_orders_lakehouse"
ORDERS = "/warehouse/raw/orders.csv"
TABLES = ("orders", "orders_daily")
CATALOG = "http://iceberg-rest:8181"
METADATA = Path("/events/iceberg-metadata")
#: Where the directory transport appends; counted before and after the run.
EVENTS = "/events/directory/spark.jsonl"
#: The Java client's transports (openlineage.yml is the Python client's).
CONFIG = "/lab/openlineage-spark.yml"


def _parent(variable: str) -> tuple[str, str, str] | None:
    """`namespace/job/run` from the provider's macro, or None outside Airflow."""
    value = os.environ.get(variable, "")
    parts = value.rsplit("/", 2)
    return (parts[0], parts[1], parts[2]) if len(parts) == 3 else None


def _lineage(builder: SparkSession.Builder) -> SparkSession.Builder:
    conf = {
        "spark.extraListeners": "io.openlineage.spark.agent.OpenLineageSparkListener",
        "spark.openlineage.namespace": "acme",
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


def _ids(variable: str) -> list[str]:
    """Customer ids from a space-separated environment variable the DAG sets."""
    return os.environ.get(variable, "").split()


def _erased_at(spark: SparkSession) -> str:
    """When `acme.orders`' latest snapshot that removed rows was committed, as a UTC
    TIMESTAMP literal: epoch milliseconds from Spark, so the session's time zone
    plays no part, and the offset in the literal says UTC."""
    row = spark.sql(
        "SELECT unix_millis(max(committed_at)) FROM lake.acme.orders.snapshots "
        "WHERE operation IN ('overwrite', 'delete')"
    ).first()
    if row is None or row[0] is None:
        raise SystemExit("EXPIRE without a DELETE before it: acme.orders removed no rows")
    at = datetime.fromtimestamp(row[0] // 1000, UTC)
    return at.strftime("%Y-%m-%d %H:%M:%S.") + f"{row[0] % 1000:03d}+00:00"


def _export(ds: str) -> None:
    for table in TABLES:
        with urllib.request.urlopen(f"{CATALOG}/v1/namespaces/acme/tables/{table}") as r:
            metadata = json.load(r)["metadata"]
        path = METADATA / ds / f"acme.{table}.metadata.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(metadata, indent=2, sort_keys=True) + "\n")


def main() -> None:
    ds = os.environ["DS"]
    erased, deleting, expire = _ids("ERASED"), _ids("DELETE"), os.environ.get("EXPIRE") == "1"
    # Read by the JVM pyspark starts, which inherits this process's environment.
    os.environ["OPENLINEAGE_CONFIG"] = CONFIG
    before = _lines(EVENTS)
    builder = (
        SparkSession.builder.appName(APP)
        .master("local[2]")
        # A few dozen rows need little; Spark's default takes a quarter of the machine's
        # memory per driver, and with two Spark jobs, dbt and Marquez in one VM the
        # scheduler starved: DAG parsing passed its 50s limit and a task lost its
        # heartbeat (qedro-lab#1, 2026-12-06).
        .config("spark.driver.memory", "1g")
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
    # The CSV's columns, all strings, as the table had them when it was rebuilt from
    # the CSV each day.
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.acme.orders
          (order_id STRING, customer_id STRING, amount_eur STRING, ordered_on STRING)
        USING iceberg
        """
    )
    spark.read.option("header", True).csv(ORDERS).createOrReplaceTempView("today")
    gone = ", ".join(f"'{c}'" for c in erased) or "''"
    # The CSV holds every order to date; the MERGE adds those the table does not hold,
    # never one from a customer the scenario erased.
    spark.sql(
        f"""
        MERGE INTO lake.acme.orders t
        USING (SELECT * FROM today WHERE customer_id NOT IN ({gone})) s
        ON t.order_id = s.order_id
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    if deleting:
        listed = ", ".join(f"'{c}'" for c in deleting)
        spark.sql(f"DELETE FROM lake.acme.orders WHERE customer_id IN ({listed})")
    daily = (
        spark.table("lake.acme.orders")
        .groupBy("ordered_on")
        .agg(
            F.count("*").alias("orders"),
            F.sum(F.col("amount_eur").cast("decimal(12,2)")).alias("revenue_eur"),
        )
    )
    daily.writeTo("lake.acme.orders_daily").createOrReplace()
    if expire:
        # Every snapshot older than the erasure's commit, on both tables, and none
        # after it: the commit's own snapshot is what shows qedro when the rows went.
        # Expiring up to now, as the first run of #10 did, removed it too, and qedro
        # could then only take the instant from --since and withheld the mark.
        # expire_snapshots removes the snapshots strictly older than older_than, and
        # the files only they referenced, so remove_orphan_files is not needed.
        older_than = _erased_at(spark)
        for table in TABLES:
            spark.sql(
                f"CALL lake.system.expire_snapshots(table => 'acme.{table}', "
                f"older_than => TIMESTAMP '{older_than}', retain_last => 1)"
            )
    _export(ds)
    spark.stop()
    # The listener logs a transport it cannot build and carries on, so a run can
    # succeed and send nothing; that is a failure here, with Spark's log above it.
    if _lines(EVENTS) == before:
        raise SystemExit(f"openlineage-spark sent no events to {EVENTS}")


if __name__ == "__main__":
    main()
