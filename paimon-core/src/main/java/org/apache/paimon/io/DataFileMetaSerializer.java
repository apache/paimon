/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.io;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ObjectSerializer;

import java.util.ArrayList;
import java.util.List;

import static org.apache.paimon.utils.InternalRowUtils.fromStringArrayData;
import static org.apache.paimon.utils.InternalRowUtils.toStringArrayData;
import static org.apache.paimon.utils.SerializationUtils.deserializeBinaryRow;
import static org.apache.paimon.utils.SerializationUtils.serializeBinaryRow;

/** Serializer for {@link DataFileMeta}. */
public class DataFileMetaSerializer extends ObjectSerializer<DataFileMeta> {

    private static final long serialVersionUID = 1L;

    static final RowType LEGACY_STATS_SCHEMA = legacyStatsSchema();

    private final boolean geometryBounds;

    public DataFileMetaSerializer() {
        this(DataFileMeta.SCHEMA, true);
    }

    private DataFileMetaSerializer(RowType schema, boolean geometryBounds) {
        super(schema);
        this.geometryBounds = geometryBounds;
    }

    /** Serializer for data-file rows written before value statistics included geometry bounds. */
    public static DataFileMetaSerializer legacyStatsSerializer() {
        return new DataFileMetaSerializer(LEGACY_STATS_SCHEMA, false);
    }

    private static RowType legacyStatsSchema() {
        RowType schema = DataFileMeta.SCHEMA;
        List<DataField> fields = new ArrayList<>(schema.getFields());
        int valueStatsPosition = schema.getFieldIndex(DataFileMeta.VALUE_STATS);
        fields.set(
                valueStatsPosition,
                fields.get(valueStatsPosition).newType(SimpleStats.SCALAR_SCHEMA));
        return schema.copy(fields);
    }

    @Override
    public InternalRow toRow(DataFileMeta meta) {
        long[] writeColsSequences = meta.writeColsSequences();
        return GenericRow.of(
                BinaryString.fromString(meta.fileName()),
                meta.fileSize(),
                meta.rowCount(),
                serializeBinaryRow(meta.minKey()),
                serializeBinaryRow(meta.maxKey()),
                meta.keyStats().toScalarRow(),
                geometryBounds ? meta.valueStats().toRow() : meta.valueStats().toScalarRow(),
                meta.minSequenceNumber(),
                meta.maxSequenceNumber(),
                meta.schemaId(),
                meta.level(),
                toStringArrayData(meta.extraFiles()),
                meta.creationTime(),
                meta.deleteRowCount().orElse(null),
                meta.embeddedIndex(),
                meta.fileSource().map(FileSource::toByteValue).orElse(null),
                toStringArrayData(meta.valueStatsCols()),
                meta.externalPath().map(BinaryString::fromString).orElse(null),
                meta.firstRowId(),
                meta.writeCols() == null ? null : toStringArrayData(meta.writeCols()),
                writeColsSequences == null ? null : new GenericArray(writeColsSequences));
    }

    @Override
    public DataFileMeta fromRow(InternalRow row) {
        return DataFileMeta.create(
                row.getString(0).toString(),
                row.getLong(1),
                row.getLong(2),
                deserializeBinaryRow(row.getBinary(3)),
                deserializeBinaryRow(row.getBinary(4)),
                SimpleStats.fromRow(row.getRow(5, 3)),
                SimpleStats.fromRow(
                        row.getRow(
                                6,
                                geometryBounds
                                        ? SimpleStats.SCHEMA.getFieldCount()
                                        : SimpleStats.SCALAR_SCHEMA.getFieldCount())),
                row.getLong(7),
                row.getLong(8),
                row.getLong(9),
                row.getInt(10),
                fromStringArrayData(row.getArray(11)),
                row.getTimestamp(12, 3),
                row.isNullAt(13) ? null : row.getLong(13),
                row.isNullAt(14) ? null : row.getBinary(14),
                row.isNullAt(15) ? null : FileSource.fromByteValue(row.getByte(15)),
                row.isNullAt(16) ? null : fromStringArrayData(row.getArray(16)),
                row.isNullAt(17) ? null : row.getString(17).toString(),
                row.isNullAt(18) ? null : row.getLong(18),
                row.isNullAt(19) ? null : fromStringArrayData(row.getArray(19)),
                row.isNullAt(20) ? null : fromLongArray(row.getArray(20)));
    }

    private static long[] fromLongArray(InternalArray array) {
        long[] result = new long[array.size()];
        for (int i = 0; i < array.size(); i++) {
            result[i] = array.getLong(i);
        }
        return result;
    }
}
