# qedro-lab

Every place [qedro](https://github.com/cordata-tech/qedro) reads OpenLineage from, run
on one machine with Docker Compose, and real emitters writing to all of them at once.
It exists so that qedro's readers are tested against the systems a pilot actually
runs rather than against mocks, and so that the captures in qedro's
`tests/fixtures/` can be produced again by anyone, from a pinned set of versions.

Everything in it is fictitious: ACME Finanz GmbH, its customers *Kundin 0001* and
onwards in Musterstadt, 00000, and addresses at `.example`, as in `qedro demo`.

## What runs

| Component | Version | What it stands for |
|---|---|---|
| Marquez, its database and web UI | 0.51.1, Postgres 16.16 | the OpenLineage backend qedro reads over HTTP |
| Apache Kafka | 4.4.0, single node | a topic the events also land on |
| moto | 5.2.5 | S3 |
| fake-gcs-server | 1.56.1 | Google Cloud Storage |
| Azurite | 3.38.0 | Azure Blob Storage |
| a directory, `events/directory` | | files on a disk |
| Postgres, the warehouse | 16.16 | where ACME transforms its data, standing in for Redshift |
| Apache Airflow with its OpenLineage provider | 3.4.0, provider 2.21.0 | ACME's daily DAG |
| dbt-core with dbt-postgres, through `dbt-ol` | 1.12.7, 1.11.0, openlineage-dbt 1.55.0 | ACME's CRM and billing models, run from the DAG |
| art30-emit | 0.3.0 | a task that emits its own purpose and legal basis, and the fund feed's jobs with the code each ran |
| Spark with openlineage-spark, in a venv of its own | 4.1.4 on Java 21, openlineage-spark 1.55.0 | ACME's lakehouse jobs: the day's orders into Iceberg tables, one read into the other, with each table's metadata exported each day, and the customers into a Delta table whose history is exported each day, and a report by city read from that table |
| Delta Lake, in Spark | 4.4.1 (`delta-spark_4.1_2.13`, `delta-storage`) | the customers table, with deletion vectors, from which day 8 erases a customer (#1) |
| Apache Iceberg's REST catalog | fixture 1.10.1, Iceberg 1.12.0 in Spark | the catalog the lakehouse tables are named by, with their files in S3; day 8 deletes a customer's orders from `acme.orders` (#10) |
| pipeline-runtime, in a venv of its own | 0.2.12 | a second team's pipelines, emitting the `processing` facet, provenance and classification |
| qedro, with its PDF extra | 0.55.0 | the reader under test, and what `lab records` writes with |
| OpenSSH's `ssh-keygen`, from Debian trixie | trixie's `openssh-client` | the keys people sign their sign-offs with, and what qedro checks the signatures with |

Every Python emitter uses one OpenLineage configuration, `lab/openlineage.yml`, whose
composite transport sends each event to all six destinations. That is the
arrangement qedro's [pilot guide](https://github.com/cordata-tech/qedro/blob/main/docs/pilot.md)
recommends for keeping a copy of events beside an existing backend, so the lab tests
the guide as well as the readers.

The Spark jobs send their events through openlineage-spark's Java client, which reads
no `openlineage.yml`, so their own composite transport is set in
`lab/openlineage-spark.yml`: the directory, S3, Kafka and Marquez, as a Spark
deployment would send them. The Java client has no Azure transport, and its GCS
transport takes no endpoint, so Azurite and fake-gcs-server do not receive the Spark
jobs' events, and `lab check` compares those two sources without them (#8). MinIO is absent because it stopped publishing
community images; moto's server mode stands in for S3.

Snowflake is not emulated here. No free emulator gives `dbt-ol` the names a real
account does, `snowflake://<org>-<account>` and the case Snowflake folds identifiers
to, so a Snowflake capture comes from a trial account instead, committed to qedro with
a README naming its versions: `tests/fixtures/dbt-snowflake-1.12`, with the account's
own tag views and `ACCESS_HISTORY` beside it (cordata-tech/qedro#78), from the probe in
`cordata/snowflake-dbt-probe`. Databricks' Unity Catalog names come from real captures
the same way (cordata-tech/qedro#77); the lab's Delta job stands in for its table
history (#1), and its Iceberg job for a table whose snapshots qedro reads from the
catalog's metadata (#10).

## Running it

Under Airflow's scheduler, as production runs it, which is the mode CI uses:

```bash
docker compose --profile scheduler up -d --wait          # destinations, warehouse, Airflow
docker compose exec airflow-scheduler /opt/airflow/scheduled.sh 1   # trigger day 1, wait
docker compose exec airflow-scheduler /opt/airflow/scheduled.sh 2   # day 2: more rows
docker compose run --rm lab check                        # every source read back and compared
docker compose run --rm lab summary                      # what the record says, minus run ids
docker compose run --rm lab capture <name> --days 2      # the events as a fixture for qedro
docker compose run --rm lab records --day 2              # day 2's records, as a nightly job
docker compose --profile run --profile scheduler down -v # the containers and their volumes
rm -rf events/* records/*                                # the events and records, bind-mounted
```

`lab records --day N` writes what a partner's nightly job would into `records/<date>/`:
the Art. 30 record, the assertion history, the provenance of
`acme.finance.daily_revenue` and the erasure of `acme.raw.customers` requested on the
morning of that day, each as JSON, PDF and workbook (the assertion history has no PDF
yet, cordata-tech/qedro#37). The day's window ends at that day's last event, so an
earlier day can be written again later and say the same. Sign-off files are carried
forward from the latest earlier day, as they would stay in the repository a DPO signs
in. Every day has a `status.json`, which lists the day's documents for the console to
find (qedro 0.32.0) and, once a record is signed, says whether it still matches the
day's lineage. Every day also has a `rules.json`, from `qedro rules` (qedro 0.52.0): what
each default and each rule in that day's `qedro.yaml` governs, and which of the day's
signed records an edit to it would reopen. Each day is its own directory, so any day can
be opened again, and
`records/latest` links to the newest: a console pointed at it shows the next day on
its next reload. [cordata.tech/qedro/demo/](https://cordata.tech/qedro/demo/) is the
console over the last day of one green run on `main`, rebuilt at each qedro release, and
its notice names the run, the lab commit and the qedro version.

Airflow's UI is then at <http://127.0.0.1:8080>, with the password `airflow standalone`
prints in its log. A quicker mode runs each day in one process with `airflow dags
test`, which is how the lab started and is kept for fast iteration:

```bash
docker compose up -d --wait
docker compose run --rm airflow day 1
```

It differs from a scheduled run in two ways that matter to qedro, listed under the
findings below, so captures and CI use the scheduler. The reset needs both profiles:
without them Compose leaves those services' volumes in place, and the next day reads
the last run's files.

A day is one run of the DAG in `airflow/dags/acme_daily.py`, with `airflow dags test`
at the logical date for that day, `day 1` being 2026-11-02:

```
load_raw ──┬──> dbt_run ──┬──> daily_revenue
           │              └──> newsletter_export
           └──> orders_lakehouse ──> customers_lakehouse
fraud_pipelines
```

Each task reaches OpenLineage a different way, because a pilot's DAGs do:

- `load_raw` writes the day's raw data (`lab/generate.py`, the same rows for the same
  day every time) and loads it into the warehouse. It is Python, so its lineage is
  declared, as Airflow Assets on `inlets` and `outlets`.
- `dbt_run` runs `dbt-ol`, which emits its own events and names the task's run as its
  parent through `OPENLINEAGE_PARENT_ID`, so the models sit under the task.
- `daily_revenue` is SQL through `SQLExecuteQueryOperator`, and the provider parses the
  SQL for its lineage; nobody declares any.
- `newsletter_export` runs under `art30-emit`, the one task emitting its own purpose and
  legal basis.

`check` reads every source the way a pilot would — qedro's
own reader for the directory, Marquez and the three buckets, and a Kafka consumer that
commits no offsets — and fails unless each holds the same events the same number of
times:

```
  directory  20 events, 0 skipped
  marquez    20 events, 0 skipped
  s3         20 events, 0 skipped
  gcs        20 events, 0 skipped
  azure      20 events, 0 skipped
  kafka      20 messages
  every source holds the same 20 events
```

To build a record from what the lab emitted:

```bash
docker compose run --rm --entrypoint qedro lab ropa /events/directory --config /lab/qedro.yaml
```

Marquez's web UI is at <http://127.0.0.1:3000>. Every port is bound to `127.0.0.1`,
because the emulators run with fixed, published credentials.

## The fortnight

The fourteen days are not identical. `lab/scenario.yaml` scripts what a data protection
officer at ACME lives through, one line per event, and both the DAG and `lab records`
read it, so another situation is one more line:

| Day | Date | What happens | What the records show |
|---|---|---|---|
| 3 | 2026-11-04 | Max Mustermann sends the Art. 30 record for sign-off; Erika Mustermann approves it, each signing with their own SSH key; Erika also approves, one by one, the purpose and legal basis of `billing_invoices` and of `daily_revenue`, which come from the mapping file | `ropa.json` approved, by a second person, with both signatures verified; its field review counts four of the flagged fields approved |
| 6 | 2026-11-07 | a new dbt model, `crm_customer_segments`, scores customers by spend | `status.json`: the signed record is stale, with one new activity |
| 7 | 2026-11-08 | Max regenerates | `ropa.next.json` beside it, for sign-off, naming the new activity; `ropa.diff.json` says what changed since the approved version |
| 8 | 2026-11-09 | a customer's erasure is requested; that day's dbt run leaves `billing_invoices` out, the customers job deletes `C0001` from the Delta table, and the orders job deletes `C0001`'s orders from the Iceberg table `acme.orders` | `erasure.json` names `billing_invoices` as not written since; `erasure-delta.json` takes the erasure's instant from that `DELETE` in the table's history, and says the row is still in the table's files, marked by a deletion vector, with no purge since, so the mark is withheld although the report was rebuilt after the `DELETE`; `erasure-iceberg.json` takes the instant from the `DELETE`'s snapshot in the table's metadata, and withholds the mark because `acme.orders` and `acme.orders_daily` still keep snapshots from before it |
| 9 | 2026-11-10 | Erika approves the regenerated version, which replaces the record, signing from a new laptop whose key nobody has added to the allowed-signers file; the customers job purges and vacuums the Delta table, and the orders job expires both Iceberg tables' snapshots from before the `DELETE` | `ropa.json` approved again, its approval's signature not verifying until day 12 replaces it; the erasure has reached everything; `erasure-delta.json` says the files from before are gone and, with the report rebuilt since, earns the mark; `erasure-iceberg.json` finds no snapshot from before the `DELETE` in either table and earns it too |
| 10 | 2026-11-11 | finance reclassifies `daily_revenue` from invoicing to financial reporting | the approved record is stale on that activity's purpose and legal basis |
| 11 | 2026-11-12 | Erika regenerates | `ropa.next.json` for sign-off, prepared by Erika, with `ropa.diff.json` |
| 12 | 2026-11-13 | four eyes switched off; Erika approves her own version, with her listed key | `ropa.json` approved with no second person, the approval's signature verified; in its field review the billing invoices' two approvals still hold, and `daily_revenue`'s purpose and legal basis are no longer approved, because the values Erika approved on day 3 have changed |

Once signed, a record is kept as it was signed, as it would be in the repository a DPO
works in: `lab records` builds it again only from the window and `qedro.yaml` it was
signed under (`.frozen.yaml` in each day's directory says which), so its JSON shows
where its sign-off stands, and `status.json` compares it with that night's lineage.
Since qedro 0.31.0 each change `status.json` reports carries its cause, from the
events before and after the sign-off. Each day's directory holds the `qedro.yaml` it
used.

A `sign` line with a `key` signs the entry with that person's SSH key
(cordata-tech/qedro#72). `lab records` makes the keys with `ssh-keygen` the first time
it needs them, under `events/keys/`, which neither the repository nor a CI artifact
holds, so no private key leaves the run. Each day's directory holds an
`allowed_signers` file listing Max's and Erika's public keys, and its `qedro.yaml`
names it, so every signed entry is checked. A request written by `--regenerate` is not
signed, since `qedro status` takes no key.

A `sign` line with `fields` instead of `state` runs `qedro sign --field` for each field
it names (cordata-tech/qedro#41, 0.54.0): it approves those flagged fields one by one
and leaves the record's state as it is. A regenerated version shares the record's
sign-off file, and each field approval holds the SHA-256 of its own field, so it
carries across regenerate and promote until that field's value changes.

## The fund feed: a pilot rehearsed

A second DAG, `fund_feed`, rehearses a pilot with a team that runs a
regulatory-reporting product for funds on self-hosted Airflow, custom Python in
containers, S3 and Postgres, and emits no lineage today. A provider's price file lands
in S3; custom jobs load it into Postgres, check it, compute an ongoing charges figure
per share class, and publish one document per fund back to S3. The data is made up
(`lab/funds.py`), and on day 5 the provider leaves one share class out.

What such a team changes for qedro to read it, all of it in
`airflow/dags/fund_feed.py`:

- **Airflow** gets the OpenLineage provider, so each job can name the task it ran under.
- **Each job's command** is prefixed with `art30-emit --job … --reads … --writes … --`,
  which emits what the job read and wrote around it; the job's code is unchanged.
- **The check** reports its results with the OpenLineage client, about twenty lines in
  `lab/jobs/fund_check.py`, on the COMPLETE event once the results are known.
- **One file transport** writes the events as JSON files (`lab/openlineage-funds.yml`).
  The lab writes them to `events/funds`; a team would write them to a bucket of its own,
  and qedro reads the bucket. No Marquez and no other service is needed.

`lab records` then writes `funds-provenance.json` (MF0002's document back to the
provider's file) and `funds-quality.json` (which checks ran on the prices, and the one
that failed on day 5), with their PDFs and workbooks. Each wrapped job reports the code
it ran, this repository at `LAB_COMMIT` and the path of its script, through
`art30-emit` 0.3.0's `sourceCodeLocation` facet (art30-emit#3); a team sets the same in
its job images at build time. Since qedro 0.29.0 each step of a document's provenance
also says what was checked on what it read, so MF0002's document on day 5 names the
check on the prices that failed (cordata-tech/qedro#64). What is still missing for the
record to stand on its own evidence: nothing reports whether a commit was signed.

The feed's lineage is kept apart from ACME's because fund prices are not personal data.
That is not enough: Airflow's own events for the feed's five tasks go wherever Airflow
sends everything, and with the jobs that name them as parent out of view, ACME's
Art. 30 record would list them as activities with no purpose, and withhold the mark for
it. Since qedro 0.30.0 a rule in `lab/qedro.yaml` says the feed's tasks process no
personal data (`out_of_scope`, cordata-tech/qedro#65): the record leaves them out and
names them with that reason, and would withhold the mark again if one of them touched a
dataset classified as personal data. A team whose one Airflow runs both kinds of
pipeline writes the same rule.

## What it has found so far

Each finding is fixed in the configuration, with its cause written beside the fix.

- **gcsfs 2026.10 asks each bucket its type over gRPC**, unless
  `GCSFS_EXPERIMENTAL_ZB_HNS_SUPPORT=false`. fake-gcs-server does not answer gRPC in
  plain-HTTP mode, so every write waited 60 seconds for the probe to time out before
  gcsfs fell back. Real GCS answers it; the switch is in `lab/emulators.env`.
- **A slow Marquez stores retried events again.** The OpenLineage HTTP client gives
  up after 5 seconds and retries, and Marquez keeps every attempt. Under emulation on
  arm64 its POSTs took up to 36 seconds, and one day of events arrived in Marquez with
  three duplicates; `check` caught it once it compared counts rather than sets, and
  caught it again at a 30-second timeout. The lab allows 120 seconds. A busy production Marquez can do the same, so
  whether qedro should count an identical event once is cordata-tech/qedro#58.
- **qedro reaches every emulator through the environment alone**: `AWS_ENDPOINT_URL`
  for s3fs, `STORAGE_EMULATOR_HOST` for gcsfs, and `AZURE_STORAGE_CONNECTION_STRING`
  for adlfs. An emulator is not the cloud, so this tests qedro's reading code and
  fsspec, not a real bucket's permissions.

Running Airflow found thirteen more, none of them qedro's:

- **A slow first destination costs the copies events.** The composite transport sends
  in the order listed, and Airflow's provider stops an emission after
  `[openlineage] execution_timeout`, 10 seconds by default. With Marquez listed first, a
  17-second POST was stopped after Marquez had stored a `START` and before any copy was
  written, and the directory never saw it. The copies are now listed first and the
  limit is 180 seconds. qedro's pilot guide lists the backend first, so it needs the
  same advice.
- **`airflow dags test` is not a scheduled run, in two ways qedro sees.** It emits the
  DAG run's `COMPLETE` but never its `START`. And it files hook-level lineage under
  the wrong task: each SQL statement a hook ran becomes a child job,
  `acme_daily.newsletter_export.hll_query.1` to `.4`, which are `daily_revenue`'s four
  statements filed under the task that ran next, with day 2's twice over. qedro then
  listed four activities with no datasets and no purpose, and left out
  `newsletter_export`, which those children made a parent. Under the scheduler, with
  each task in a process of its own, neither happens: the DAG run emits both events,
  no `hll_query` job appears, and `daily_revenue`'s own events carry its lineage,
  `marts.billing_invoices` → `finance.daily_revenue`. So this is the one-process test
  command rather than a provider bug, and captures come from the scheduler.
- **A task that succeeded has 20 seconds for its listeners.** Under the scheduler,
  Airflow keeps a successful task's process for `[core] task_success_overtime`, 20
  seconds by default, and then ends it. `daily_revenue`'s `COMPLETE` to six
  destinations took longer: the directory and two buckets received it, Azure, Kafka
  and Marquez did not, and the task's log stops at the start of the emission. The lab
  allows 180 seconds.
- **The standalone API server answers heartbeats slowly under load.** With every
  Airflow component in one container beside Marquez under Rosetta, heartbeat requests
  took 20 to 32 seconds, the server ended one task as no longer running, and the retry
  succeeded. The run's lineage then carries a `FAIL` and a second attempt, which is a
  real shape but a lab artefact here; a deployment with its own API server should not
  see it.
- **An emitter needs the packages its transports need.** pipeline-runtime 0.2.12
  honours `OPENLINEAGE_CONFIG` (pipeline-runtime#17), but its `run` extra installs
  `openlineage-python` without `fsspec` or `kafka`, so a composite with bucket
  children failed with *fsspec is not available*. Its venv here installs them
  beside it, and its README now says so (pipeline-runtime#18).
- **On Linux, Airflow cannot write a bind mount it does not own.** The image runs as
  uid 50000 and the runner's checkout belongs to the runner, so the first CI run
  failed with `Permission denied: '/events/directory'`; on macOS the file sharing
  hides ownership. Airflow runs as `${AIRFLOW_UID:-50000}:0`, as Airflow's own
  Compose file does, and CI writes its uid to `.env` first.
- **A DAG with a schedule runs on its own once unpaused.** With `schedule="@daily"`, the
  scheduler started a run for today beside the day the lab triggered, loading day 20's
  data. The DAG has no schedule; every day is triggered for its logical date.
- **`up --wait` fails on a one-shot service** that exited with 0, so the buckets are
  created at the start of each day instead.
- **A fresh Airflow container can outrun its own DAG import limit.** The first import
  discovers every provider, and while Marquez ran its migrations under emulation that
  took longer than `[core] dagbag_import_timeout`'s 30 seconds, so day 1 failed before
  any task ran. The limit is 180 seconds.
- **`airflow dags test` exits 0 when the DAG run fails.** `airflow/day.sh` reads the
  run's state back with `airflow dags state` and fails unless it is `success`; before
  that, a failed load reported success.
- **The Postgres provider 7 hands out psycopg 3 connections**, which have no
  `copy_expert`; the load uses psycopg 3's `cursor.copy`.
- **`dbt-ol` starts `dbt` by name**, so with dbt in a virtualenv of its own, as it is
  here to keep its dependencies away from Airflow's, that venv has to be first on
  `PATH`.
- **Marquez's first start on a fresh volume** runs its migrations under emulation and
  outlasted its healthcheck, failing `up --wait`; it has a five-minute start period.

Adding Spark (#8) found six more:

- **openlineage-spark 1.55.0 sent nothing through a composite transport holding
  Kafka.** Given as Spark settings, `…transports.kafka.properties.bootstrap.servers`
  was split at its dots into nested keys, Kafka's configuration could not be built,
  the whole composite failed, and the listener threw on every event while the job
  succeeded. The transports are YAML in `lab/openlineage-spark.yml`, where the key
  stays whole. OpenLineage fixed it after 1.55.0 (PR #5117, issue #4985).
- **The Java client cannot read `openlineage.yml`**, which is the Python client's
  spelling of the same transports, and `OPENLINEAGE_CONFIG` names it for every Airflow
  process. The job names its own file before Spark starts.
- **The Java client reaches four of the six destinations.** It has no Azure transport,
  and its GCS transport takes no endpoint, so neither emulator receives the Spark job's
  events; `lab check` compares those two without them.
- **A listener that cannot start fails silently.** The first CI run passed every check
  with no Spark event in any source, because every source was equally empty. The job
  now fails when it sent nothing, and so does `lab check`.
- **The Java client appends to one file**, `spark.jsonl`, a line per event, where the
  Python client writes a file per event; `lab records` and `capture` read both.
- **Airflow 3.4.0's image is Debian 13**, not 12, so Java is 21; and its task logs are
  JSON lines with `"level": "error"`, which `scheduled.sh` now prints for a failed day.
- **Two Spark jobs at once starved the scheduler** (#1). With the customers job beside
  the orders job, day 1 stalled: each Spark driver took Spark's default quarter of the
  VM's memory, both ran over 20 minutes on about 15 seconds of CPU and sent no event,
  parsing `acme_daily.py` passed Airflow's 50-second limit again and again (60 to 252
  seconds), and the scheduler lost the customers task's heartbeat and killed it. Alone,
  the job ran in under a minute. Each driver is now capped at 1g and the customers job
  runs after the orders job; the run that showed it shared the VM with another
  project's Kubernetes cluster, which made it worse.
- **Open-source Delta writes the history Databricks does.** Delta Lake 4.4.1 on Spark
  4.1 records a `DELETE` with deletion vectors, the `VACUUM` that removes nothing before
  a purge, the `REORG … APPLY (PURGE)` and the `VACUUM` after it as a Databricks SQL
  warehouse did, so `erasure-delta.json` reads day 8 as still holding the row and day 9
  as the files gone (cordata-tech/qedro#81, #89). Spark's in-memory catalog forgets the
  table between days, so it has a location of its own. Since qedro 0.41.0 the record
  takes its instant from that `DELETE` rather than from `--since` (cordata-tech/qedro#82).
  The customers job also writes a report by city from the table each day, which gives
  the erasure a descendant to measure, so since qedro 0.41.1 `erasure-delta.json` earns
  the mark on day 9, when the report has been rebuilt since the `DELETE` and the history
  shows the files gone, and withholds it on day 8, when the deletion vector still marks
  the row in the table's files.
- **The Java client's S3 transport overwrites an event that shares a millisecond with
  another.** It names each object after the event's time in epoch milliseconds
  (`<fileNamePrefix><millis>.json`, openlineage-java 1.55.0). On day 1 of both runs of
  #10 (2026-12-08 and 2026-12-09), the Iceberg job's first `MERGE` sent two `RUNNING`
  events of one run with the same `eventTime`, one from Spark's job start and one from
  the SQL execution, and S3 kept only the second, so it held one event fewer than the
  directory, Marquez and Kafka (1,178 of 1,179 the first time). Nothing logged an
  error. `lab check` now expects one
  Spark event per millisecond in S3, prints how many the object names overwrote, and
  still fails on any other difference.
- **Expiring an Iceberg table's snapshots up to the present also expires the snapshot
  that dates the erasure.** In the same run the orders job expired both tables with
  `older_than` a second ahead and `retain_last => 1`, which removed the `DELETE`'s
  `overwrite` snapshot with all those before it. From day 9 on, `erasure-iceberg.json`
  found no snapshot from before the erasure in either table, but could take the
  erasure's instant only from `--since`, and withheld the mark for that. The job now
  expires only the snapshots older than the `DELETE`'s commit, so the table keeps the
  one qedro dates the erasure by.

## What comes next

- [#1](https://github.com/cordata-tech/qedro-lab/issues/1) warehouse shapes: whether
  BigQuery joins, decided when a design partner needs it. Spark writing through a
  catalog is #8's, done; Delta with its history is `customers_lakehouse`; Snowflake is
  captured from a trial account (above).

## Licence

Apache-2.0, as qedro.
