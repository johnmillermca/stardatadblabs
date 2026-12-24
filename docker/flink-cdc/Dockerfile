FROM docker.io/eclipse-temurin:17-jdk AS builder

# ── Compile SchemalessHistory against the oracle CDC JAR ─────────────────────
# The oracle CDC jar contains MemoryDatabaseHistory (and all its transitive
# Debezium dependencies) so it is sufficient as a compile-time classpath.
COPY jars/flink-cdc-pipeline-connector-oracle-3.7.0-1.20.jar /tmp/oracle-cdc.jar
COPY src/main/java/stardata/SchemalessHistory.java /tmp/stardata/SchemalessHistory.java

RUN mkdir -p /tmp/classes/stardata && \
    javac -cp /tmp/oracle-cdc.jar \
          -d /tmp/classes \
          /tmp/stardata/SchemalessHistory.java && \
    jar cf /tmp/stardata-history.jar -C /tmp/classes .

# ── Patch flink-sql-connector-oracle-cdc-3.0.1 ─────────────────────────────
# 1. LOB start SCN bug: with debezium.lob.enabled=true the first LogMiner pass resets the start SCN
#    to the offset's commit_scn, which Flink CDC always stores as 0 -> ORA-01291.  The patched
#    LogMinerOracleOffsetContextLoader raises commit_scn to the offset SCN.
# 2. `op_type` metadata column — see below.
# A jar can only be updated ONCE with `jar uf` (a second update fails on the module descriptor), so
# every class patched into a connector jar is compiled and added in a single step.
COPY --from=docker.io/apache/flink:1.20.1-java17 /opt/flink/lib/flink-table-api-java-uber-1.20.1.jar /tmp/flink-table-uber.jar
COPY jars/flink-sql-connector-oracle-cdc-3.0.1.jar /tmp/oracle-sql-cdc.jar
COPY src/main/java/io/debezium/connector/oracle/logminer/LogMinerOracleOffsetContextLoader.java /tmp/patch/LogMinerOracleOffsetContextLoader.java
COPY src/main/java/com/ververica/cdc/connectors /tmp/patch-op/src
RUN mkdir -p /tmp/patch-classes && \
    javac -cp /tmp/oracle-sql-cdc.jar:/tmp/flink-table-uber.jar -d /tmp/patch-classes \
          /tmp/patch/LogMinerOracleOffsetContextLoader.java \
          /tmp/patch-op/src/oracle/table/OracleReadableMetaData.java && \
    jar uf /tmp/oracle-sql-cdc.jar -C /tmp/patch-classes .

# ── Add the `op_type` metadata column to the Oracle / PostgreSQL / MongoDB SQL sources ──
# 'I' insert (or snapshot read), 'U' update, 'D' delete.  Flink only hands RowKind to the sink and
# the Doris sink never receives UPDATE_BEFORE, so without this an insert and an update are
# indistinguishable downstream; the "history" write mode flags every row with it.
COPY jars/flink-sql-connector-postgres-cdc-3.0.1.jar /tmp/postgres-sql-cdc.jar
COPY jars/flink-sql-connector-mongodb-cdc-3.0.1.jar /tmp/mongodb-sql-cdc.jar
RUN set -e; for spec in postgres:PostgreSQLReadableMetadata mongodb:MongoDBReadableMetadata; do \
      c=${spec%%:*}; n=${spec#*:}; \
      mkdir -p /tmp/patch-op/classes-$c; \
      javac -cp /tmp/$c-sql-cdc.jar:/tmp/flink-table-uber.jar -d /tmp/patch-op/classes-$c \
            /tmp/patch-op/src/$c/table/$n.java; \
      jar uf /tmp/$c-sql-cdc.jar -C /tmp/patch-op/classes-$c . ; \
    done

# ── Download Flink SQL CDC source connectors from Maven Central ───────────────
# These are the standard SQL-level CDC connectors (3.0.1) for use with
# Flink SQL / Table API — separate from the pipeline-connector variants above.
#   flink-sql-connector-postgres-cdc  3.0.1  — PostgreSQL WAL (SQL source)
#   flink-sql-connector-oracle-cdc    3.0.1  — Oracle LogMiner (SQL source)
#   flink-sql-connector-mongodb-cdc   3.0.1  — MongoDB change streams (SQL source)
FROM docker.io/eclipse-temurin:17-jdk AS cdc-downloader
RUN apt-get update && apt-get install -y --no-install-recommends wget && rm -rf /var/lib/apt/lists/*

ARG MVN=https://repo1.maven.org/maven2/com/ververica
RUN wget -q -O /tmp/flink-sql-connector-postgres-cdc-3.0.1.jar \
      "${MVN}/flink-sql-connector-postgres-cdc/3.0.1/flink-sql-connector-postgres-cdc-3.0.1.jar" && \
    wget -q -O /tmp/flink-sql-connector-oracle-cdc-3.0.1.jar \
      "${MVN}/flink-sql-connector-oracle-cdc/3.0.1/flink-sql-connector-oracle-cdc-3.0.1.jar" && \
    wget -q -O /tmp/flink-sql-connector-mongodb-cdc-3.0.1.jar \
      "${MVN}/flink-sql-connector-mongodb-cdc/3.0.1/flink-sql-connector-mongodb-cdc-3.0.1.jar"

# ─────────────────────────────────────────────────────────────────────────────
FROM docker.io/apache/flink:1.20.1-java17

# ── Python support for Flink Python UDFs ─────────────────────────────────────
# Installs Python 3 + pip + apache-flink (pyflink) so that LANGUAGE PYTHON
# UDFs (like mask_text) can be executed by PythonEnvUtils.startPythonProcess.
RUN apt-get update && apt-get install -y --no-install-recommends \
      python3 python3-pip python3-dev \
    && pip3 install --no-cache-dir apache-flink==1.20.1 \
    && ln -sf /usr/bin/python3 /usr/bin/python \
    && rm -rf /var/lib/apt/lists/*

# ── CDC + Kafka + Doris connectors ───────────────────────────────────────────
# All JARs go into /opt/flink/lib.
#
# IMPORTANT: We use flink-sql-connector-*-cdc-3.0.1 (SQL Table API connectors).
# The pipeline connectors (3.7.0) register the SAME 'oracle-cdc'/'postgres-cdc'
# DynamicTableFactory identifiers → class-path conflict → "Multiple factories" error.
# DO NOT put both on the classpath.  Only the SQL connectors go into /opt/flink/lib.
# The runtime JAR is kept because it contains shared Debezium utilities.
#
# Connectors bundled:
#   flink-sql-connector-kafka        3.4.0-1.20   — Kafka source/sink
#   flink-cdc-runtime                3.7.0-1.20   — Flink CDC core runtime (shared utils)
#   flink-connector-mongodb          2.0.0-1.20.0 — MongoDB base connector
#   flink-doris-connector-1.20       26.3.0       — Doris sink (stream load)
#   ojdbc11                          23.x         — Oracle JDBC driver
#   stardata-history                 local        — SchemalessHistory fix
#   flink-sql-connector-postgres-cdc 3.0.1        — PostgreSQL CDC (SQL Table API)
#   flink-sql-connector-oracle-cdc   3.0.1        — Oracle CDC   (SQL Table API)
#   flink-sql-connector-mongodb-cdc  3.0.1        — MongoDB CDC  (SQL Table API)
# NOT included (conflict with sql-connectors above):
#   flink-cdc-pipeline-connector-oracle-3.7.0-1.20.jar
#   flink-cdc-pipeline-connector-postgres-3.7.0-1.20.jar

COPY jars/flink-sql-connector-kafka-3.4.0-1.20.jar          /opt/flink/lib/
COPY jars/flink-cdc-runtime-3.7.0-1.20.jar                  /opt/flink/lib/
COPY jars/flink-connector-mongodb-2.0.0-1.20.0.jar          /opt/flink/lib/
COPY jars/flink-doris-connector-1.20-26.3.0.jar             /opt/flink/lib/
COPY jars/ojdbc11.jar                                        /opt/flink/lib/
COPY --from=builder /tmp/stardata-history.jar                /opt/flink/lib/
COPY --from=builder /tmp/postgres-sql-cdc.jar                 /opt/flink/lib/flink-sql-connector-postgres-cdc-3.0.1.jar
COPY --from=builder /tmp/oracle-sql-cdc.jar                   /opt/flink/lib/flink-sql-connector-oracle-cdc-3.0.1.jar
COPY --from=builder /tmp/mongodb-sql-cdc.jar                  /opt/flink/lib/flink-sql-connector-mongodb-cdc-3.0.1.jar

# ── mask_text Python UDF archive ─────────────────────────────────────────────
COPY mask_udf.zip                                            /opt/flink/lib/
