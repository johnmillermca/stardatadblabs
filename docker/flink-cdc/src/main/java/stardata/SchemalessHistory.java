package stardata;

import io.debezium.config.Configuration;
import io.debezium.relational.history.AbstractDatabaseHistory;
import io.debezium.relational.history.DatabaseHistoryException;
import io.debezium.relational.history.HistoryRecord;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;

/**
 * SchemalessHistory — in-memory AbstractDatabaseHistory implementation that:
 *
 *  1. Always reports its storage as existing (fixes the MemoryDatabaseHistory
 *     exists()=false crash on task restart with latest-offset).
 *
 *  2. Stores and recovers HistoryRecords in a thread-safe in-memory list so
 *     the Debezium connector can recover the high-watermark SCN written at the
 *     end of the initial snapshot phase.
 *
 * Problem this fixes (exists()=false):
 *   HistorizedRelationalDatabaseSchema.recover() calls history.exists() at
 *   stream-split startup.  With MemoryDatabaseHistory the in-memory history
 *   map is empty on every TaskManager restart (it was populated only during
 *   the snapshot phase of a prior attempt), so exists() returns false and the
 *   connector throws:
 *     DebeziumException: The db history topic or its content is fully or
 *     partially missing
 *
 * Problem this fixes (SCN 0 with initial mode):
 *   When scan.startup.mode=initial, Oracle CDC runs a chunk snapshot then
 *   switches to LogMiner streaming.  At the end of the snapshot phase Debezium
 *   writes the high-watermark SCN into the history store via storeRecord() so
 *   the streaming phase can read it back and start from that SCN instead of 0.
 *   The original SchemalessHistory was a no-op for storeRecord/recoverRecords,
 *   so the SCN was never stored → streaming started at SCN 0 → DebeziumException:
 *     "Online REDO LOG files do not contain the offset scn 0."
 *
 * Fix:
 *   - storeRecord: appends to a thread-safe in-memory list.
 *   - recoverRecords: replays all stored records to the consumer.
 *   - exists / storageExists: always return true.
 *
 * The list is scoped to the classloader lifetime (one per TaskManager JVM) which
 * is sufficient: Flink restores Debezium state from its own checkpoint, not from
 * this history store, on task restart.  The history list only needs to survive
 * the duration of a single snapshot→stream transition within one JVM instance.
 */
public class SchemalessHistory extends AbstractDatabaseHistory {

    private static final List<HistoryRecord> RECORDS =
            Collections.synchronizedList(new ArrayList<>());

    @Override
    protected void storeRecord(HistoryRecord record) throws DatabaseHistoryException {
        if (record != null) {
            RECORDS.add(record);
        }
    }

    @Override
    protected void recoverRecords(Consumer<HistoryRecord> records) {
        synchronized (RECORDS) {
            for (HistoryRecord record : RECORDS) {
                records.accept(record);
            }
        }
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
