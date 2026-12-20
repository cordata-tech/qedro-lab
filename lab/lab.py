"""Create the buckets, and check qedro reads the same events from every source.

    docker compose run --rm airflow day 1   # a day of ACME's DAG, run by Airflow
    docker compose run --rm lab check       # every source read, and compared
    docker compose run --rm lab summary     # the record's stable part, for CI
    docker compose run --rm lab capture airflow-3.4 --days 2   # a fixture for qedro
    docker compose run --rm lab records --day 1   # what a partner's nightly job writes

Each emitter sends every event to every destination through the composite transport
in openlineage.yml. `check` then reads them back the way a pilot would — with qedro's
own reader for the directory, Marquez and the three buckets, and a consumer that
commits no offsets for Kafka — and fails unless every source holds the same events.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import uuid
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import fsspec
import yaml

# The environment overrides are for running `records` outside the container.
EVENTS = Path(os.environ.get("LAB_EVENTS", "/events/directory"))
#: The fund feed's lineage, written apart from ACME's (openlineage-funds.yml).
FUND_EVENTS = Path(os.environ.get("LAB_FUND_EVENTS", "/events/funds"))
FUND_CONFIG = Path(__file__).parent / "funds.yaml"
RECORDS = Path(os.environ.get("LAB_RECORDS", "/records"))
CONFIG = Path(__file__).parent / "qedro.yaml"
#: Where the customers job exports its Delta table's history each day, and the key
#: qedro gives the table from its `symlinks` (lab/jobs/customers_lakehouse.py).
DELTA_HISTORY = Path(os.environ.get("LAB_DELTA_HISTORY", "/events/delta-history"))
DELTA_TABLE = "file:/warehouse/delta/acme.customers"
#: Where the orders job exports its Iceberg tables' metadata each day, and the key
#: qedro gives `acme.orders` from its `symlinks` (lab/jobs/orders_lakehouse.py, #10).
ICEBERG_METADATA = Path(os.environ.get("LAB_ICEBERG_METADATA", "/events/iceberg-metadata"))
ICEBERG_TABLE = "http://iceberg-rest:8181/acme.orders"
REPO = Path(os.environ.get("LAB_REPO", "/repo"))
#: Where `capture` writes a fixture; overridden to capture from a CI run's artifact.
CAPTURES = Path(os.environ.get("LAB_CAPTURES", "/captures"))
BUCKET = "openlineage"

#: Each source as a pilot would pass it to qedro, beside the name the check prints.
SOURCES = {
    "directory": str(EVENTS),
    "marquez": "http://marquez:5000",
    "s3": f"s3://{BUCKET}/events/",
    "gcs": f"gs://{BUCKET}/events/",
    "azure": f"az://{BUCKET}/events/",
}

#: The Spark applications of ACME's lakehouse jobs, orders in Iceberg (#8) and
#: customers in Delta (#1): every job each sends is named after it. Their events go
#: through the Java client, which has no Azure transport and no endpoint setting for
#: GCS, so those two sources are compared without them. A str.startswith tuple.
SPARK_APP = ("acme_orders_lakehouse", "acme_customers_lakehouse")
SPARK_UNREACHED = ("gcs", "azure")
#: The sources the Spark jobs reach through the Java client's S3 transport, which
#: names each object after the event's time in epoch milliseconds
#: (`<fileNamePrefix><millis>.json`, S3Transport in openlineage-java 1.55.0), so of two
#: events in the same millisecond the second overwrites the first. The Iceberg job's
#: first MERGE sent two RUNNING events of one run with the same eventTime, and S3 kept
#: one of them (qedro-lab#10). Such a source must hold exactly one event of each
#: millisecond the directory holds several Spark events in; anything else is a
#: difference as before.
SPARK_PER_MILLISECOND = ("s3",)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _filesystems() -> dict[str, fsspec.AbstractFileSystem]:
    """The emulators' filesystems, opened with the options openlineage.yml gives the
    transports, so the bucket the emitters write to is the one created here."""
    return {
        "s3": fsspec.filesystem("s3", endpoint_url="http://s3:5000", key="lab", secret="lab"),
        "gcs": fsspec.filesystem(
            "gcs", endpoint_url="http://gcs:4443", token="anon", project="qedro-lab"
        ),
        "azure": fsspec.filesystem(
            "abfs", connection_string=os.environ["AZURE_STORAGE_CONNECTION_STRING"]
        ),
    }


def setup() -> None:
    """Create the bucket in each emulator, the fund feed's bucket in S3, and the
    directories; harmless when they exist."""
    EVENTS.mkdir(parents=True, exist_ok=True)
    FUND_EVENTS.mkdir(parents=True, exist_ok=True)
    for name, fs in _filesystems().items():
        if not fs.exists(BUCKET):
            fs.mkdir(BUCKET)
            print(f"  created {name} bucket {BUCKET}")
    s3 = _filesystems()["s3"]
    # The fund feed's lineage, and the files of the lakehouse job's Iceberg tables.
    for bucket in ("funds", "warehouse"):
        if not s3.exists(bucket):
            s3.mkdir(bucket)
            print(f"  created s3 bucket {bucket}")


def _key(event: dict) -> tuple[str, str, str]:
    return (event["run"]["runId"], event["eventType"], event["eventTime"])


def _qedro(source: str) -> tuple[Counter[tuple[str, str, str]], Counter[tuple[str, str, str]], str]:
    """Every event's key, those of the Spark job's events apart, and a summary."""
    from qedro import sources

    events, report = sources.read(source)

    def key(e) -> tuple[str, str, str]:
        return (e.run.run_id, e.event_type, e.event_time.isoformat() if e.event_time else "")

    keys = Counter(key(e) for e in events)
    spark = Counter(key(e) for e in events if e.job.name.startswith(SPARK_APP))
    return keys, spark, f"{report.events} events, {report.skipped_records} skipped"


def _kafka() -> tuple[Counter[tuple[str, str, str]], Counter[tuple[str, str, str]], str]:
    """Every event on the topic, read with a fresh group that never commits: reading
    must not move anyone's offsets, which is the read-only rule a reader would keep."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
            "group.id": f"qedro-lab-check-{uuid.uuid4()}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    topic = os.environ["KAFKA_TOPIC"]
    partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
    consumer.assign([TopicPartition(topic, p, 0) for p in partitions])
    raw = []
    while (message := consumer.poll(5)) is not None:
        if message.error() is None:
            raw.append(json.loads(message.value()))
    consumer.close()
    keys = Counter((r, t, _normalise(at)) for r, t, at in map(_key, raw))
    spark = Counter(
        (r, t, _normalise(at))
        for event in raw
        if event["job"]["name"].startswith(SPARK_APP)
        for r, t, at in [_key(event)]
    )
    return keys, spark, f"{len(raw)} messages"


def _normalise(at: str) -> str:
    return datetime.fromisoformat(at).isoformat()


def _millisecond(key: tuple[str, str, str]) -> int:
    """The event's time as the Java S3 transport names its object: epoch milliseconds,
    the microseconds cut off as Instant.toEpochMilli does."""
    return (datetime.fromisoformat(key[2]) - EPOCH) // timedelta(milliseconds=1)


def _one_per_millisecond(
    spark: Counter[tuple[str, str, str]], held: Counter[tuple[str, str, str]]
) -> tuple[Counter[tuple[str, str, str]], int]:
    """The Spark events a `SPARK_PER_MILLISECOND` source should hold, given the
    directory's `spark` and the Spark events the source `held`, and how many of the
    directory's events the transport's naming overwrote.

    Of a millisecond the directory holds several Spark events in, the source is
    expected to hold the one it does, when it holds exactly one and that one is among
    them; otherwise all of them, so a missing or a foreign event still shows."""
    in_directory: dict[int, Counter[tuple[str, str, str]]] = {}
    for key, count in spark.items():
        in_directory.setdefault(_millisecond(key), Counter())[key] += count
    in_source: dict[int, Counter[tuple[str, str, str]]] = {}
    for key, count in held.items():
        in_source.setdefault(_millisecond(key), Counter())[key] += count
    expected: Counter[tuple[str, str, str]] = Counter()
    overwritten = 0
    for millisecond, events in in_directory.items():
        kept = in_source.get(millisecond, Counter())
        if events.total() > 1 and kept.total() == 1 and next(iter(kept)) in events:
            expected += kept
            overwritten += events.total() - 1
        else:
            expected += events
    return expected, overwritten


def check() -> int:
    """Read every source and compare it with the directory. Exit 1 on any difference.

    Compared with counts, not as sets: a source holding one event twice — a backend
    that stored a retried POST again — has to fail here rather than match.

    The sources the Spark job's transports cannot reach (`SPARK_UNREACHED`) are
    compared with the directory less the Spark job's events, and must hold none. Those
    that keep one Spark event per millisecond (`SPARK_PER_MILLISECOND`) are compared
    with the directory less the Spark events their object names overwrote, and the
    check says how many those were.
    """
    found: dict[str, Counter[tuple[str, str, str]]] = {}
    spark_in: dict[str, Counter[tuple[str, str, str]]] = {}
    failed = False
    for name, source in [*SOURCES.items(), ("kafka", "kafka")]:
        try:
            keys, spark, summary = _kafka() if name == "kafka" else _qedro(source)
        except Exception as error:
            print(f"  {name:<10} could not be read: {type(error).__name__}: {error}")
            failed = True
            continue
        found[name] = keys
        spark_in[name] = spark
        print(f"  {name:<10} {summary}")
    reference = found.get("directory", Counter())
    without_spark = reference - spark_in.get("directory", Counter())
    # A Spark job whose listener sent nothing leaves every source equal, so the
    # comparison alone would pass; the first run of #8 did exactly that.
    if "directory" in found and not spark_in.get("directory"):
        failed = True
        print(f"  the directory holds no events from the Spark jobs, {', '.join(SPARK_APP)}")
    overwrote: list[str] = []
    for name, keys in found.items():
        expected = without_spark if name in SPARK_UNREACHED else reference
        if name in SPARK_PER_MILLISECOND:
            spark, overwritten = _one_per_millisecond(
                spark_in.get("directory", Counter()), spark_in[name]
            )
            expected = without_spark + spark
            if overwritten:
                overwrote.append(name)
                print(
                    f"  {name} keeps one Spark event per millisecond, the Java client's "
                    f"object name: {overwritten} overwritten by another in the same one"
                )
        if keys != expected:
            failed = True
            print(
                f"  {name} differs from the directory: {(expected - keys).total()} missing, "
                f"{(keys - expected).total()} extra"
            )
    if not failed:
        print(
            f"  every source holds the same {reference.total()} events, "
            f"{', '.join(SPARK_UNREACHED)} without the Spark job's "
            f"{(reference - without_spark).total()}"
            + (f", {', '.join(overwrote)} less those overwritten" if overwrote else "")
        )
    return 1 if failed else 0


#: What a record says that a second run of the same days must say again. Run ids,
#: event times and timestamps change every run, so they stay out.
STABLE = ("job", "domain", "reads", "writes", "classification", "unclassified", "gaps")


def _value(field: object) -> object:
    if isinstance(field, dict):
        return {k: field.get(k) for k in ("value", "provenance") if k in field}
    return field


def summary() -> dict:
    """The record qedro builds from the directory, reduced to what is stable.

    Compared in CI against `expected/summary.json`, so an emitter or qedro release
    that changes what the record says shows up as a diff to review.
    """
    out = subprocess.run(
        ["qedro", "ropa", str(EVENTS), "--config", str(CONFIG), "--format", "json"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    record = json.loads(out)
    activities = [
        {
            **{k: a.get(k) for k in STABLE},
            "purpose": _value(a.get("purpose")),
            "legal_basis": _value(a.get("legal_basis")),
        }
        for a in record["activities"]
    ]
    return {
        "complete": record["complete"],
        "earned": record["earned"],
        "reasons": record["reasons"],
        "activities": sorted(activities, key=lambda a: a["job"]),
    }


def _versions() -> list[str]:
    """Every pinned image and package, read from the files that pin them."""
    pins: list[str] = []
    for line in (REPO / "compose.yaml").read_text().splitlines():
        match = re.match(r"\s+[\w-]+: &[\w-]+ (\S+)$", line)
        if match:
            pins.append(match.group(1))
    for name in ("airflow/Dockerfile", "airflow/requirements-airflow.txt",
                 "airflow/requirements-tools.txt", "airflow/requirements-pipeline-runtime.txt",
                 "airflow/requirements-spark.txt", "lab/requirements.txt"):  # fmt: skip
        for line in (REPO / name).read_text().splitlines():
            line = line.strip()
            # The Spark job's jars, fetched by the Dockerfile from Maven Central (#8).
            jar = re.match(r"[\w./-]+/([\w.-]+)/([\d.]+)/\1-\2\.jar", line)
            if jar:
                pins.append(f"{jar.group(1)}=={jar.group(2)} (Maven Central)")
                continue
            if line.startswith("RUN "):
                continue
            if line.startswith("FROM "):
                pins.append(line.removeprefix("FROM "))
            elif "==" in line and not line.startswith("#"):
                pins.append(line)
    return sorted(set(pins))


def _directory_events() -> list[dict]:
    """Every event in the directory: a file each from the Python client, a line each
    in the Spark job's spark.jsonl, which the Java client appends to (#8)."""
    events = []
    for path in sorted(EVENTS.iterdir()):
        events += [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    return events


def capture(name: str, days: int) -> None:
    """Write the events of the first *days* days, ordered by time, with a README naming
    every version that produced them, in the shape qedro's `tests/fixtures/` uses.

    A directory holding more days, such as a CI run's artifact of the fortnight, is
    cut at the last event of day *days*, which is how `lab records` bounds a day.
    """
    from datetime import datetime

    # As datetimes: the Java client writes milliseconds and `Z`, the Python client
    # microseconds and `+00:00`, so their strings do not sort together.
    end = datetime.fromisoformat(_day(days)[2])
    events = [e for e in _directory_events() if datetime.fromisoformat(e["eventTime"]) <= end]
    events.sort(key=lambda e: (e["eventTime"], e["run"]["runId"], e["eventType"]))
    target = CAPTURES / name
    target.mkdir(parents=True, exist_ok=False)
    (target / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
    jobs = sorted({f"{e['job']['namespace']}/{e['job']['name']}" for e in events})
    pins = "\n".join(f"- `{p}`" for p in _versions())
    job_lines = "\n".join(f"- `{j}`" for j in jobs)
    (target / "README.md").write_text(
        f"Real OpenLineage from qedro-lab, not hand-written.\n\n"
        f"`events.jsonl` is {len(events)} events from the first {days} days of ACME's DAG, "
        f"`scheduled.sh 1` to `scheduled.sh {days}` under Airflow's scheduler on a fresh "
        f"stack, written on {date.today().isoformat()} with `lab capture {name} --days "
        f"{days}`, between "
        f"{events[0]['eventTime']} and {events[-1]['eventTime']}. Every name in it is "
        f"fictitious.\n\n## Versions\n\n{pins}\n\n## Jobs\n\n{job_lines}\n"
    )
    print(f"  wrote {len(events)} events and a README to {target}")


#: The day `scheduled.sh 1` runs; day N is N - 1 days after it.
FIRST_DAY = date(2026, 11, 2)

#: The fortnight's events, a line each (qedro-lab#7).
SCENARIO = Path(__file__).parent / "scenario.yaml"

#: The provenance the nightly job writes, as a partner would point it: the published
#: revenue figure's.
PROVENANCE = "postgres://warehouse:5432/acme.finance.daily_revenue"

#: The fund document the fund feed's provenance walks back from: MF0002's, whose
#: institutional share class the provider leaves out on one day of the scenario.
FUND_DOCUMENT = "s3://funds/reports/kid/MF0002.pdf"

#: Beside each day's records, which of them are frozen and how each was built. Not
#: `.json`, so a console reading the directory does not take it for a record.
FROZEN = ".frozen.yaml"

#: The SSH keys people sign with (cordata-tech/qedro#72), made on first use and kept
#: under events/, which no artifact uploads whole, so no private key leaves the run.
KEYS = Path(os.environ.get("LAB_KEYS", "/events/keys"))

#: Whose each key is, as the allowed-signers file names them. A key missing here is
#: one nobody added to the file, so a signature made with it does not verify.
SIGNERS = {"max": "max@acme.example", "erika": "erika@acme.example"}

#: Beside each day's records: the allowed-signers file that day's `qedro.yaml` names.
ALLOWED_SIGNERS = "allowed_signers"


def _signing_key(name: str) -> Path:
    """The private key *name* signs with, made with ssh-keygen the first time."""
    key = KEYS / name
    if not key.exists():
        KEYS.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", name, "-f", str(key)],
            check=True,
        )
    return key


def _allowed_signers(target: Path) -> None:
    """Write the allowed-signers file beside *target*'s records: each person in
    `SIGNERS` with the public half of their key, for qedro's sign-off namespace."""
    lines = []
    for name, identity in SIGNERS.items():
        public = _signing_key(name).with_suffix(".pub").read_text().split()[:2]
        lines.append(f'{identity} namespaces="qedro-signoff" {" ".join(public)}\n')
    (target / ALLOWED_SIGNERS).write_text("".join(lines))


def _day(day: int) -> tuple[str, str, str]:
    """The logical date of day *day*, and the first and last event of its DAG run.

    Events carry the time they were sent, not the day the DAG ran for, so the day is
    found through the logical date Airflow's run facet names. Its first event stands
    for the morning a customer's erasure was requested; its last ends the window, so
    a day's records describe that day even when they are written again later.
    """
    logical = (FIRST_DAY + timedelta(days=day - 1)).isoformat()
    times = []
    # The Spark job's events carry no Airflow facet and are passed over here.
    for event in _directory_events():
        run = event["run"].get("facets", {}).get("airflow", {}).get("dagRun", {})
        if str(run.get("logical_date", "")).startswith(logical):
            times.append(event["eventTime"])
    if not times:
        raise SystemExit(f"day {day} ({logical}) has no events: run scheduled.sh {day} first")
    return logical, min(times), max(times)


def _write(*args: str) -> None:
    """Run qedro as a scheduled job would. A record that withholds the mark still
    exits 0; anything else that is not 0 is a failure the job should stop on."""
    result = subprocess.run(
        [os.environ.get("QEDRO", "qedro"), *args], capture_output=True, text=True
    )
    if result.returncode != 0:
        sys.stderr.write(result.stdout + result.stderr)
        raise SystemExit(f"qedro {args[0]} exited {result.returncode}")


def _compare(target: Path) -> None:
    """Compare each next version in *target* with the record it would replace.

    Beside them as `<name>.diff.json`, so a reviewer reads what changed before
    approving (qedro-platform#16). Run in the day's directory, so the comparison
    names each side by its file name. `qedro diff` exits 5 when it finds changes,
    which is what it is run for here; anything else that is not 0 is a failure.
    """
    for next_version in sorted(target.glob("*.next.json")):
        before = next_version.name.replace(".next.json", ".json")
        diff = next_version.name.replace(".next.json", ".diff.json")
        result = subprocess.run(
            [
                os.environ.get("QEDRO", "qedro"),
                *("diff", before, next_version.name, "--format", "json", "--out", diff),
            ],
            cwd=target,
            capture_output=True,
            text=True,
        )
        if result.returncode not in (0, 5):
            sys.stderr.write(result.stdout + result.stderr)
            raise SystemExit(f"qedro diff exited {result.returncode}")


def _steps() -> list[dict]:
    return yaml.safe_load(SCENARIO.read_text()) or []


def _merge(into: dict, change: dict) -> None:
    for key, value in change.items():
        if isinstance(value, dict) and isinstance(into.get(key), dict):
            _merge(into[key], value)
        else:
            into[key] = value


def _config(day: int, target: Path) -> Path:
    """qedro.yaml as it stands on *day*: lab/qedro.yaml with every `map` and `config`
    line up to that day applied, written beside the day's records so each record
    names the configuration it was built with. It names the allowed-signers file
    written beside it, so each signed sign-off entry is checked (qedro#72)."""
    config = yaml.safe_load(CONFIG.read_text())
    config.setdefault("signoff", {})["allowed_signers"] = ALLOWED_SIGNERS
    _allowed_signers(target)
    for step in _steps():
        if step["day"] <= day:
            _merge(config, {"jobs": step.get("map", {}), **step.get("config", {})})
    path = target / "qedro.yaml"
    path.write_text(
        f"# ACME's qedro.yaml on day {day}: lab/qedro.yaml with lab/scenario.yaml's\n"
        "# changes up to this day.\n" + yaml.safe_dump(config, sort_keys=False)
    )
    return path


def _build(target: Path, file: str, args: list[str]) -> None:
    """Write *file* and its PDF and workbook from *args*, with the sign-off it shares
    with its record where one exists: `ropa.next.json` is a version of `ropa.json`."""
    stem = file.removesuffix(".json")
    signoff = target / f"{stem.split('.')[0]}.signoff.json"
    extra = ["--signoff", str(signoff)] if signoff.exists() else []
    # qedro writes no PDF of the assertion history yet (cordata-tech/qedro#37).
    for suffix in ("json", "xlsx") if args[0] == "quality" else ("json", "pdf", "xlsx"):
        _write(*args, *extra, "--out", str(target / f"{stem}.{suffix}"))


def records(day: int) -> None:
    """Write day *day*'s records into records/<date>/ as a partner's nightly job would,
    then do what the scenario's people do that day, as JSON, PDF and workbook.

    A record nobody has signed is built afresh each night. One that has been signed is
    frozen, as it would be in the repository a DPO signs in: it is built again only
    from the window and configuration it was signed with, so it still says what it
    said, and `status.json` compares it with the night's lineage. Regenerating writes
    the fresh version beside it as `ropa.next.json`; promoting replaces the record with
    it. Each day is its own directory, written from the day before, so any day can be
    opened again, and writing one again replaces it.
    """
    logical, _, until = _day(day)
    target = RECORDS / logical
    shutil.rmtree(target, ignore_errors=True)
    target.mkdir(parents=True)
    days = sorted(p for p in RECORDS.iterdir() if re.fullmatch(r"\d{4}-\d{2}-\d{2}", p.name))
    earlier = [p for p in days if p.name < logical]
    frozen: dict[str, list[str]] = {}
    if earlier:
        for signoff in earlier[-1].glob("*.signoff.json"):
            shutil.copy2(signoff, target / signoff.name)
        if (earlier[-1] / FROZEN).exists():
            frozen = yaml.safe_load((earlier[-1] / FROZEN).read_text()) or {}

    config = _config(day, target)
    source, window = str(EVENTS), ["--config", str(config), "--until", until]
    fresh = {
        "ropa.json": ["ropa", source, *window],
        "quality.json": ["quality", source, *window],
        "provenance.json": ["provenance", source, *window, "--dataset", PROVENANCE],
    }
    # The fund feed's records, from its own lineage and configuration: one fund
    # document's provenance, and which checks ran on the prices and whether they held.
    if FUND_EVENTS.is_dir() and any(FUND_EVENTS.iterdir()):
        funds = [str(FUND_EVENTS), "--config", str(FUND_CONFIG), "--until", until]
        fresh["funds-provenance.json"] = ["provenance", *funds, "--dataset", FUND_DOCUMENT]
        fresh["funds-quality.json"] = ["quality", *funds]
    # An erasure is written from the morning it was requested on, every day after.
    erasures = [s for s in _steps() if "erase" in s and s["day"] <= day]
    if erasures:
        asked = erasures[-1]
        fresh["erasure.json"] = [
            "erasure",
            source,
            *window,
            "--dataset",
            asked["erase"],
            "--since",
            _day(asked["day"])[1],
        ]
    # The customer the Delta job erased, from the day of its DELETE, read with the
    # table's history as the job exported it that day (#1, cordata-tech/qedro#81, #89).
    deleted = [s for s in _steps() if "delete" in s.get("delta", {}) and s["day"] <= day]
    history = DELTA_HISTORY / logical
    if deleted and history.is_dir():
        fresh["erasure-delta.json"] = [
            "erasure",
            source,
            *window,
            "--dataset",
            DELTA_TABLE,
            "--since",
            _day(deleted[-1]["day"])[1],
            "--table-history",
            str(history),
        ]
    # The same customer's orders, erased from the Iceberg table, read with both tables'
    # metadata as the orders job exported it that day (#10, cordata-tech/qedro#91).
    dropped = [s for s in _steps() if "delete" in s.get("iceberg", {}) and s["day"] <= day]
    metadata = ICEBERG_METADATA / logical
    if dropped and metadata.is_dir():
        fresh["erasure-iceberg.json"] = [
            "erasure",
            source,
            *window,
            "--dataset",
            ICEBERG_TABLE,
            "--since",
            _day(dropped[-1]["day"])[1],
            "--table-metadata",
            str(metadata),
        ]
    for file, args in {**fresh, **frozen}.items():
        _build(target, file, frozen.get(file, args))

    acted = False
    for step in (s for s in _steps() if s["day"] == day):
        if "sign" in step:
            sign = step["sign"]
            file = f"{sign['record']}.json"
            frozen.setdefault(file, fresh.get(file, []))
            note = ["--note", sign["note"]] if "note" in sign else []
            key = ["--key", str(_signing_key(sign["key"]))] if "key" in sign else []
            # `fields` approves flagged fields one by one and leaves the record's state
            # as it is (cordata-tech/qedro#41, 0.54.0); `state` moves the record.
            if "fields" in sign:
                what = [arg for name in sign["fields"] for arg in ("--field", name)]
            else:
                what = ["--state", sign["state"]]
            _write(
                "sign",
                str(target / file),
                "--as",
                sign["as"],
                *what,
                *note,
                *key,
                "--config",
                str(config),
            )
        elif "regenerate" in step:
            before = set(target.glob("*.next.json"))
            _write(
                "status",
                str(target),
                "--against",
                source,
                *window,
                "--regenerate",
                "--as",
                step["regenerate"]["as"],
            )
            for written in set(target.glob("*.next.json")) - before:
                # The version regenerate wrote is tonight's fresh record of the same kind.
                frozen[written.name] = fresh[written.name.replace(".next", "")]
        elif "promote" in step:
            stem = step["promote"]["record"]
            frozen[f"{stem}.json"] = frozen.pop(f"{stem}.next.json")
            for old in target.glob(f"{stem}.next.*"):
                old.unlink()
        else:
            continue
        acted = True
    if acted:
        # Built again so each record's own JSON says where its sign-off now stands.
        for file, args in frozen.items():
            _build(target, file, args)
    (target / FROZEN).write_text(yaml.safe_dump(frozen, sort_keys=True))

    # What each rule and default in the day's qedro.yaml governs, and which of the
    # records above an edit to it would reopen (cordata-tech/qedro#50, 0.52.0), after
    # the day's sign-offs so it reads their states. The console's Rules page shows it.
    _write(
        "rules",
        source,
        *window,
        "--records",
        str(target),
        "--format",
        "json",
        "--out",
        str(target / "rules.json"),
    )
    # Before the index, so the index lists the comparison it writes.
    _compare(target)
    # Every day, signed or not: status.json is also the index of the day's
    # documents, which the console reads to find them (qedro 0.32.0,
    # qedro-platform#5). With nothing signed it compares nothing.
    _write(
        "status",
        str(target),
        "--against",
        source,
        *window,
        "--format",
        "json",
        "--out",
        str(target / "status.json"),
    )
    # records/latest names the newest day, relative so it holds outside the container
    # too: a console pointed at it shows a new day on its next reload. Writing an
    # earlier day again leaves it where it is.
    latest = RECORDS / "latest"
    if latest.is_symlink():
        latest.unlink()
    latest.symlink_to(max(logical, *(d.name for d in days)))
    print(f"  wrote {logical}'s records to {target}")


def main() -> int:
    parser = argparse.ArgumentParser(prog="lab")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("setup", help="create the buckets")
    sub.add_parser("check", help="read every source and compare")
    sub.add_parser("summary", help="the stable part of the record, as JSON")
    capture_cmd = sub.add_parser("capture", help="write the events as a fixture")
    capture_cmd.add_argument("name")
    capture_cmd.add_argument("--days", type=int, required=True)
    records_cmd = sub.add_parser("records", help="write a day's records, as a nightly job")
    records_cmd.add_argument("--day", type=int, required=True)
    args = parser.parse_args()
    if args.command == "records":
        records(args.day)
    elif args.command == "setup":
        setup()
    elif args.command == "summary":
        print(json.dumps(summary(), indent=2, sort_keys=True))
    elif args.command == "capture":
        capture(args.name, args.days)
    else:
        return check()
    return 0


if __name__ == "__main__":
    sys.exit(main())
