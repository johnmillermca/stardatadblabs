/*
 * StarData patch of Flink CDC 3.0.1 PostgreSQLReadableMetadata.
 *
 * Adds the metadata column  op_type  (STRING NOT NULL): the kind of source operation behind a
 * row — 'I' insert / snapshot read, 'U' update, 'D' delete.  Flink CDC only exposes RowKind to
 * the sink, and a Doris sink never sees UPDATE_BEFORE, so an insert and an update look the same
 * downstream; the "history" write mode needs them apart.  Every other constant is unchanged.
 */
package com.ververica.cdc.connectors.postgres.table;

import com.ververica.cdc.connectors.shaded.org.apache.kafka.connect.data.Struct;
import com.ververica.cdc.debezium.table.MetadataConverter;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.DataType;

/** Defines the supported metadata columns for {@link PostgreSQLReadableMetadata}. */
public enum PostgreSQLReadableMetadata {
    TABLE_NAME("table_name", DataTypes.STRING().notNull(),
            (MetadataConverter) record -> StringData.fromString(((Struct) record.value()).getStruct("source").getString("table"))),
    SCHEMA_NAME("schema_name", DataTypes.STRING().notNull(),
            (MetadataConverter) record -> StringData.fromString(((Struct) record.value()).getStruct("source").getString("schema"))),
    DATABASE_NAME("database_name", DataTypes.STRING().notNull(),
            (MetadataConverter) record -> StringData.fromString(((Struct) record.value()).getStruct("source").getString("db"))),
    OP_TS("op_ts", DataTypes.TIMESTAMP_LTZ(3).notNull(),
            (MetadataConverter) record -> TimestampData.fromEpochMillis(
                    (Long) ((Struct) record.value()).getStruct("source").get("ts_ms"))),
    OP_TYPE("op_type", DataTypes.STRING().notNull(),
            (MetadataConverter) record -> {
                String op = ((Struct) record.value()).getString("op");
                return StringData.fromString("u".equals(op) ? "U" : "d".equals(op) ? "D" : "I");
            });

    private final String key;
    private final DataType dataType;
    private final MetadataConverter converter;

    PostgreSQLReadableMetadata(String key, DataType dataType, MetadataConverter converter) {
        this.key = key;
        this.dataType = dataType;
        this.converter = converter;
    }

    public String getKey() {
        return key;
    }

    public DataType getDataType() {
        return dataType;
    }

    public MetadataConverter getConverter() {
        return converter;
    }
}
