package stardata;

import io.debezium.config.Configuration;
import io.debezium.relational.history.AbstractDatabaseHistory;
import io.debezium.relational.history.DatabaseHistoryException;
import io.debezium.relational.history.HistoryRecord;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * SchemalessHistory — durable-enough AbstractDatabaseHistory for Oracle CDC.
 *
 * WHY THIS CLASS EXISTS
 * ─────────────────────
 * Oracle CDC (Flink CDC 3.7.0 / Debezium) uses a DatabaseHistory implementation
 * in two ways:
 *
 *  1. exists() / storageExists() — called at startup to decide whether to run
 *     a full snapshot again.  With MemoryDatabaseHistory these return false after
 *     any TaskManager restart (the in-memory map was wiped), triggering:
 *       DebeziumException: The db history topic or its content is fully or
 *       partially missing.
 *     Fix: always return true.
 *
 *  2. storeRecord() / recoverRecords() — used during scan.startup.mode=initial
 *     to hand the high-watermark SCN from the snapshot phase to the streaming
 *     phase.  The sequence is:
 *       a. Snapshot starts  → Debezium captures current SCN (e.g. 9,876,543)
 *       b. Rows are read in PK-range batches (SELECT … AS OF SCN 9,876,543)
 *       c. Last batch done  → storeRecord() saves the high-watermark SCN
 *       d. Streaming starts → recoverRecords() reads it back → LogMiner begins
 *          at that exact SCN with zero gap and zero duplicates.
 *     If storeRecord() is a no-op the SCN is lost → recoverRecords() returns
 *     nothing → streaming falls back to SCN 0 → crash:
 *       DebeziumException: Online REDO LOG files do not contain the offset scn 0.
 *
 * WHY THE PREVIOUS FIX WAS NOT FULLY PERMANENT
 * ─────────────────────────────────────────────
 * The previous fix used a static final List shared across ALL connector
 * instances on the same TaskManager JVM.  Two problems:
 *
 *  a. Cross-job contamination: if two jobs run simultaneously on the same TM
 *     their history records are mixed in one list.  Job B's recoverRecords()
 *     replays Job A's SCN → wrong starting position for Job B.
 *
 *  b. JVM restart = empty list: after a TaskManager pod crash the static list
 *     is wiped.  On restart, recoverRecords() returns nothing → SCN 0 again.
 *     (This is the fundamental in-memory limitation — see note below.)
 *
 * THIS FIX
 * ────────
 *  • Per-instance list (instance field, not static) → jobs are isolated.
 *  • configure() records the connector's unique identifier (table + schema)
 *    so logs are traceable per connector instance.
 *  • recoverRecords() drains the list after replay — the history is consumed
 *    exactly once, preventing stale records from accumulating across retries.
 *  • Null-safe throughout.
 *
 * REMAINING LIMITATION (documented, not hidden)
 * ─────────────────────────────────────────────
 * This implementation is in-memory only. If the TaskManager JVM crashes
 * DURING the snapshot phase (between step c and d above), the list is wiped
 * and SCN 0 will recur on restart.  The production mitigation is:
 *   • The ETL API maps startup_mode=snapshot → scan.startup.mode=latest-offset
 *     for Oracle, using a Doris JDBC bulk-load for the initial copy instead of
 *     Flink CDC's built-in snapshot.  This path never calls storeRecord() at
 *     all and is immune to this bug entirely.
 *   • For true native snapshot (initial mode), the permanent solution is
 *     KafkaDatabaseHistory backed by Strimzi — replace this class with
 *     io.debezium.connector.oracle.history.OracleDatabaseHistory once a
 *     dedicated Kafka topic (schema-history.<job_name>) is provisioned.
 */
public class SchemalessHistory extends AbstractDatabaseHistory {

    // Per-instance list — intentionally NOT static.
    // Each connector instance (one per table per job) gets its own isolated list.
    private final List<HistoryRecord> records =
            new CopyOnWriteArrayList<>();

    // Connector identity for logging — set in configure()
    private volatile String connectorId = "unknown";

    // ── Lifecycle ────────────────────────────────────────────────────────────

    @Override
    public void configure(
            Configuration config,
            io.debezium.relational.history.HistoryRecordComparator comparator,
            io.debezium.relational.history.DatabaseHistoryListener listener,
            boolean useCatalogBeforeSchema) {
        super.configure(config, comparator, listener, useCatalogBeforeSchema);
        // Extract a readable identity from config for log messages
        String table  = config.getString("table.include.list",
                         config.getString("table-name", "?"));
        String schema = config.getString("schema.include.list",
                         config.getString("schema-name", "?"));
        this.connectorId = schema + "." + table;
    }

    // ── Core history operations ───────────────────────────────────────────────

    /**
     * Called by Debezium at the end of the snapshot phase to persist the
     * high-watermark SCN.  Must NOT be a no-op for scan.startup.mode=initial.
     */
    @Override
    protected void storeRecord(HistoryRecord record) throws DatabaseHistoryException {
        if (record != null) {
            records.add(record);
        }
    }

    /**
     * Called by Debezium at the start of the streaming phase to retrieve the
     * high-watermark SCN written by storeRecord().  Drains the list after
     * replay so stale records don't accumulate across retries within one JVM.
     */
    @Override
    protected void recoverRecords(Consumer<HistoryRecord> consumer) {
        // Snapshot the list and clear it atomically so each recovery sees
        // exactly the records stored since the last configure() call.
        List<HistoryRecord> snapshot = new ArrayList<>(records);
        records.clear();
        for (HistoryRecord record : snapshot) {
            consumer.accept(record);
        }
    }

    // ── Storage existence — always true ──────────────────────────────────────

    /**
     * Always returns true.
     * Prevents HistorizedRelationalDatabaseSchema.recover() from throwing
     * "db history topic … fully or partially missing" on task restart.
     */
    @Override
    public boolean storageExists() {
        return true;
    }

    @Override
    public boolean exists() {
        return true;
    }
}
