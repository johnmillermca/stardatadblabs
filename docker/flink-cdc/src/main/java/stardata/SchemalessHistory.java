package stardata;

import io.debezium.config.Configuration;
import io.debezium.relational.history.AbstractDatabaseHistory;
import io.debezium.relational.history.DatabaseHistoryException;
import io.debezium.relational.history.HistoryRecord;

import java.util.function.Consumer;

/**
 * SchemalessHistory — minimal AbstractDatabaseHistory implementation that
 * always reports its storage as existing.
 *
 * Problem this solves:
 *   HistorizedRelationalDatabaseSchema.recover() calls history.exists() at
 *   stream-split startup.  With MemoryDatabaseHistory the in-memory history
 *   map is empty on every TaskManager restart (it was populated only during
 *   the snapshot phase of a prior attempt), so exists() returns false and the
 *   connector throws:
 *     DebeziumException: The db history topic or its content is fully or
 *     partially missing
 *   This breaks Oracle CDC with scan.startup.mode=latest-offset (no snapshot
 *   phase at all) and after any task restart.
 *
 * Fix:
 *   Return true from exists() and storageExists() unconditionally.
 *   storeRecord / recoverRecords are no-ops: with latest-offset there is no
 *   DDL history to store or replay — the connector reads the live schema from
 *   Oracle via LogMiner.  The "history" topic/file/map is never needed.
 */
public class SchemalessHistory extends AbstractDatabaseHistory {

    @Override
    protected void storeRecord(HistoryRecord record) throws DatabaseHistoryException {
        // no-op: history is not persisted; we rely on the live Oracle schema
    }

    @Override
    protected void recoverRecords(Consumer<HistoryRecord> records) {
        // no-op: nothing to recover; LogMiner starts fresh each time
    }

    @Override
    public boolean storageExists() {
        return true;
    }

    @Override
    public boolean exists() {
        return true;
    }
}
