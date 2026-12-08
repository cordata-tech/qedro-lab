# Airflow with its OpenLineage provider, and dbt and art30-emit in a virtualenv of
# their own: dbt and Airflow pin conflicting dependencies, and keeping them apart is
# how most deployments run dbt from Airflow. pipeline-runtime gets a third, for the
# same reason.
FROM apache/airflow:3.4.0-python3.12

COPY requirements-airflow.txt requirements-tools.txt requirements-pipeline-runtime.txt \
     requirements-spark.txt /tmp/
RUN pip install --no-cache-dir "apache-airflow==3.4.0" -r /tmp/requirements-airflow.txt

USER root
# Java for Spark: 21, the one Debian 13 (trixie), this image's base, ships, as the
# image's own label says (debian13); Spark 4.1 runs on it. curl, which fetches the
# jars, comes with the image and is not asked for here: the image prefers Docker's
# dhi.io packages, and on 2026-12-08 dhi.io's curl +dhi2 needed a libssl 3.5.10 it
# did not have, so asking for curl, and with it that upgrade, failed the build.
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
 && rm -rf /var/lib/apt/lists/*
RUN python -m venv /opt/tools && python -m venv /opt/pipeline-runtime && python -m venv /opt/spark \
 && chown -R airflow: /opt/tools /opt/pipeline-runtime /opt/spark \
 && mkdir -p /warehouse && chown airflow:0 /warehouse && chmod 2775 /warehouse
USER airflow
RUN /opt/tools/bin/pip install --no-cache-dir -r /tmp/requirements-tools.txt
RUN /opt/pipeline-runtime/bin/pip install --no-cache-dir -r /tmp/requirements-pipeline-runtime.txt
RUN /opt/spark/bin/pip install --no-cache-dir -r /tmp/requirements-spark.txt

# The listener, Iceberg's runtime and AWS bundle, the Java client's S3 transport and
# the Kafka client its Kafka transport needs (openlineage-java builds against 4.3.2),
# into pyspark's own jars directory: one class loader for all of them, which Spark
# asks for when a connector and the listener meet. Each is checked against the SHA-1
# Maven Central publishes beside it. Versions as posted on qedro-lab#8; Delta Lake
# 4.4.1 for Spark 4.1 and its one runtime dependency, delta-storage, for ACME's
# customers table, whose history qedro reads (qedro-lab#1, cordata-tech/qedro#81).
ARG MAVEN=https://repo1.maven.org/maven2
RUN cd /opt/spark/lib/python3.12/site-packages/pyspark/jars && for jar in \
      io/openlineage/openlineage-spark_2.13/1.55.0/openlineage-spark_2.13-1.55.0.jar \
      io/openlineage/transports-s3/1.55.0/transports-s3-1.55.0.jar \
      org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
      org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar \
      io/delta/delta-spark_4.1_2.13/4.4.1/delta-spark_4.1_2.13-4.4.1.jar \
      io/delta/delta-storage/4.4.1/delta-storage-4.4.1.jar \
      org/apache/kafka/kafka-clients/4.3.2/kafka-clients-4.3.2.jar; do \
      name="$(basename "$jar")"; \
      curl -fsSL -o "$name" "$MAVEN/$jar"; \
      echo "$(curl -fsSL "$MAVEN/$jar.sha1" | cut -c1-40)  $name" | sha1sum -c -; \
    done
