FROM docker.io/apache/flink:1.20.1-java17

# ── CDC + Kafka + Doris connectors ───────────────────────────────────────────
# All JARs go into /opt/flink/lib so they are on the classpath for both
# JobManager, TaskManagers, and the SQL Gateway sidecar.
#
# Connectors bundled:
#   flink-sql-connector-kafka        3.4.0-1.20   — Kafka source/sink
#   flink-cdc-runtime                3.7.0-1.20   — Flink CDC core runtime
#   flink-cdc-pipeline-connector-oracle  3.7.0-1.20 — Oracle logminer CDC
#   flink-cdc-pipeline-connector-postgres 3.7.0-1.20 — Postgres WAL CDC
#   flink-connector-mongodb          2.0.0-1.20.0 — MongoDB source
#   flink-doris-connector-1.20       26.3.0       — Doris sink (stream load)
#   ojdbc11                          23.x         — Oracle JDBC driver

COPY jars/flink-sql-connector-kafka-3.4.0-1.20.jar          /opt/flink/lib/
COPY jars/flink-cdc-runtime-3.7.0-1.20.jar                  /opt/flink/lib/
COPY jars/flink-cdc-pipeline-connector-oracle-3.7.0-1.20.jar /opt/flink/lib/
COPY jars/flink-cdc-pipeline-connector-postgres-3.7.0-1.20.jar /opt/flink/lib/
COPY jars/flink-connector-mongodb-2.0.0-1.20.0.jar          /opt/flink/lib/
COPY jars/flink-doris-connector-1.20-26.3.0.jar             /opt/flink/lib/
COPY jars/ojdbc11.jar                                        /opt/flink/lib/
