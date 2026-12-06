"""ACME's customers as a Delta table, whose history says when an erasure leaves its files.

Run by the DAG's `customers_lakehouse` task with Spark 4.1, Delta Lake 4.4.1 and
openlineage-spark (qedro-lab#1). Each day it adds the day's new customers from the
customers CSV `load_raw` wrote to `acme.customers`, a Delta table in Spark's own
catalog with deletion vectors on, as Databricks makes them by default. The scenario's
`delta` lines erase a customer: `delete` on one day, which only marks the row with a
deletion vector, and `purge` on a later one, which rewrites the file without it. A
customer erased is never added back. The DAG reads those lines, as it reads the `dbt`
ones, and passes them as ERASED, DELETE and PURGE, since this job's venv holds pyspark
alone (`airflow/requirements-spark.txt`).

After the day's writes it rewrites a report read from the table, customers per city
as Parquet at /warehouse/reports/customers_by_city, so an erasure on the table has a
descendant written after it: Parquet keeps no earlier version, and an overwrite is
what openlineage-spark reports as a `lifecycleStateChange` of `OVERWRITE`, so qedro
counts the report as rebuilt (cordata-tech/qedro#82). Without it nothing read the
table, and its erasure could never earn the mark. Then it runs `VACUUM` and exports
`DESCRIBE HISTORY` to
/events/delta-history/<date>/acme.customers.history.json, named as qedro keys the
table from its `symlinks` (`file:/warehouse/delta` + `acme.customers`), for
`qedro erasure --table-history` (cordata-tech/qedro#81, #89). Open-source Delta writes
the same history Databricks does (qedro `tests/fixtures/spark-delta-erasure`).

The table's `delta.deletedFileRetentionDuration` is one second, and `VACUUM`'s check
that refuses a retention under seven days is off: a lab day passes in minutes, so the
week a real table waits between a purge and the `VACUUM` that removes the file is a
second here, which the record's dates show.

Events go through openlineage-spark.yml's transports, as `orders_lakehouse.py`'s do,
under this application's name, and the parent is the task's run.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession

#: The Spark application's name, which every job it sends starts with; `lab check`
#: picks the job's events out by it.
APP = "acme_customers_lakehouse"
CUSTOMERS = "/warehouse/raw/customers.csv"
WAREHOUSE = "/warehouse/delta"
TABLE = "acme.customers"
HISTORY = Path("/events/delta-history")
REPORT = "/warehouse/reports/customers_by_city"
EVENTS = "/events/directory/spark.jsonl"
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


def _export(spark: SparkSession, ds: str) -> None:
    rows = []
    for row in spark.sql(f"DESCRIBE HISTORY {TABLE}").collect():
        d = row.asDict(recursive=True)
        rows.append({k: (str(v) if k == "timestamp" else v) for k, v in d.items()})
    path = HISTORY / ds / f"{TABLE}.history.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(rows, indent=2, default=str) + "\n")


def main() -> None:
    ds = os.environ["DS"]
    erased, deleting, purge = _ids("ERASED"), _ids("DELETE"), os.environ.get("PURGE") == "1"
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
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.warehouse.dir", WAREHOUSE)
        # The retention check refuses a VACUUM under seven days; see the module's
        # docstring for why a lab day uses one second.
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        # A few dozen rows on two cores: the default 200 shuffle partitions made a
        # VACUUM schedule thousands of tasks in the probe for qedro#89.
        .config("spark.sql.shuffle.partitions", "2")
    )
    spark = _lineage(builder).getOrCreate()

    spark.sql("CREATE SCHEMA IF NOT EXISTS acme")
    # At a location of its own: Spark's catalog here is in memory and forgets the table
    # when the day's job ends, so each day registers the Delta table already at that
    # location. Without it the second day failed, DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION.
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {TABLE}
          (customer_id STRING, name STRING, email STRING, postcode STRING, city STRING,
           joined_on STRING)
        USING delta
        LOCATION '{WAREHOUSE}/acme.db/customers'
        TBLPROPERTIES ('delta.enableDeletionVectors' = 'true',
                       'delta.deletedFileRetentionDuration' = 'interval 1 seconds')
        """
    )
    spark.read.option("header", True).csv(CUSTOMERS).createOrReplaceTempView("today")
    gone = ", ".join(f"'{c}'" for c in erased) or "''"
    # The day's new customers, never one the scenario erased, in one file, so a later
    # DELETE shares a file with other rows and takes a deletion vector, as on a real
    # table, rather than dropping a file of its own.
    spark.sql(
        f"""
        MERGE INTO {TABLE} t
        USING (SELECT /*+ COALESCE(1) */ * FROM today WHERE customer_id NOT IN ({gone})) s
        ON t.customer_id = s.customer_id
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    if deleting:
        listed = ", ".join(f"'{c}'" for c in deleting)
        spark.sql(f"DELETE FROM {TABLE} WHERE customer_id IN ({listed})")
    if purge:
        spark.sql(f"REORG TABLE {TABLE} APPLY (PURGE)")
    # The day's report, read from the table after its writes; see the docstring.
    spark.table(TABLE).groupBy("city").count().coalesce(1).write.mode("overwrite").parquet(REPORT)
    # Past the one-second retention, so VACUUM may remove what the day's writes replaced.
    time.sleep(2)
    spark.sql(f"VACUUM {TABLE}")
    _export(spark, ds)
    spark.stop()
    # The listener logs a transport it cannot build and carries on, so a run can
    # succeed and send nothing; that is a failure here, with Spark's log above it.
    if _lines(EVENTS) == before:
        raise SystemExit(f"openlineage-spark sent no events to {EVENTS}")


if __name__ == "__main__":
    main()
