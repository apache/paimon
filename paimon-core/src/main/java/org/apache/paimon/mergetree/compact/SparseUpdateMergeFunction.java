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

package org.apache.paimon.mergetree.compact;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.schema.KeyValueFieldsExtractor;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.PrimaryKeyTableUtils.PrimaryKeyFieldsExtractor;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.apache.paimon.KeyValue.UNKNOWN_SEQUENCE;
import static org.apache.paimon.utils.InternalRowUtils.createFieldGetters;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Merges primary-key upserts by the latest write to each supplied field, including null writes. */
public class SparseUpdateMergeFunction implements MergeFunction<KeyValue> {

    // A raw row stores its writer ID and a bitmap. A merged row stores the creation version
    // and (field ID, version) pairs. A version contains the internal sequence and writer ID.
    private static final long RAW_WITH_WRITER = -2L;
    private static final long MERGED_WITH_WRITER = -3L;
    private static final UUID LEGACY_WRITER = new UUID(0L, 0L);
    private static final int WRITER_ID_BYTES = 2 * Long.BYTES;

    private static final DataField UPDATE_COLUMNS =
            new DataField(Integer.MAX_VALUE - 6, "_SPARSE_UPDATE", DataTypes.BYTES().notNull());

    private final int metadataIndex;
    private final InternalRow.FieldGetter[] getters;
    private final int[] fieldIds;
    private final Map<Integer, Integer> fieldPositions;
    private final WriteVersion[] latestFieldVersions;
    private final KeyValue result = new KeyValue();

    private InternalRow key;
    private GenericRow value;
    private WriteVersion creationVersion;
    private long latestSequence;

    private SparseUpdateMergeFunction(RowType valueType) {
        this.metadataIndex = valueType.getFieldIndex(UPDATE_COLUMNS.name());
        checkArgument(
                metadataIndex >= 0 && metadataIndex == valueType.getFieldCount() - 1,
                "Missing sparse update metadata.");
        List<DataField> fields = valueType.getFields().subList(0, metadataIndex);
        this.getters = createFieldGetters(valueType.getFieldTypes().subList(0, metadataIndex));
        this.fieldIds = new int[metadataIndex];
        this.fieldPositions = new HashMap<>();
        this.latestFieldVersions = new WriteVersion[metadataIndex];
        for (int i = 0; i < fields.size(); i++) {
            fieldIds[i] = fields.get(i).id();
            fieldPositions.put(fieldIds[i], i);
        }
    }

    @Override
    public void reset() {
        key = null;
        value = new GenericRow(metadataIndex + 1);
        creationVersion = null;
        latestSequence = UNKNOWN_SEQUENCE;
        Arrays.fill(latestFieldVersions, null);
    }

    @Override
    public void add(KeyValue kv) {
        checkArgument(kv.valueKind().isAdd(), "Sparse update supports only upsert records.");
        key = kv.key();
        latestSequence = Math.max(latestSequence, kv.sequenceNumber());
        InternalRow input = kv.value();
        ByteBuffer metadata = ByteBuffer.wrap(input.getBinary(metadataIndex));
        long header = metadata.getLong();
        boolean original = header == RAW_WITH_WRITER || header == UNKNOWN_SEQUENCE;
        boolean versioned = header == RAW_WITH_WRITER || header == MERGED_WITH_WRITER;
        WriteVersion incomingCreation;
        if (original) {
            incomingCreation = WriteVersion.read(kv.sequenceNumber(), metadata, versioned);
        } else if (versioned) {
            incomingCreation = WriteVersion.read(metadata.getLong(), metadata, true);
        } else {
            // The initial draft stored an unversioned creation sequence directly in the header.
            incomingCreation = new WriteVersion(header, LEGACY_WRITER);
        }

        // Unwritten values come from the first upsert's defaults. Keep their original
        // version independently of the latest update to the row.
        if (creationVersion == null || incomingCreation.compareTo(creationVersion) < 0) {
            creationVersion = incomingCreation;
            for (int i = 0; i < fieldIds.length; i++) {
                if (latestFieldVersions[i] == null) {
                    value.setField(i, getters[i].getFieldOrNull(input));
                }
            }
        }

        if (original) {
            BitSet suppliedFields = BitSet.valueOf(metadata);
            for (int i = 0; i < fieldIds.length; i++) {
                if (suppliedFields.get(fieldIds[i])) {
                    updateField(input, i, incomingCreation);
                }
            }
        } else {
            while (metadata.hasRemaining()) {
                Integer position = fieldPositions.get(metadata.getInt());
                WriteVersion version = WriteVersion.read(metadata.getLong(), metadata, versioned);
                if (position != null) {
                    updateField(input, position, version);
                }
            }
        }
    }

    private void updateField(InternalRow input, int position, WriteVersion version) {
        WriteVersion previous = latestFieldVersions[position];
        if (previous == null || version.compareTo(previous) >= 0) {
            latestFieldVersions[position] = version;
            value.setField(position, getters[position].getFieldOrNull(input));
        }
    }

    @Nullable
    @Override
    public KeyValue getResult() {
        if (key == null) {
            return null;
        }
        int suppliedCount = 0;
        for (WriteVersion version : latestFieldVersions) {
            if (version != null) {
                suppliedCount++;
            }
        }
        ByteBuffer metadata =
                ByteBuffer.allocate(
                        Long.BYTES
                                + WriteVersion.BYTES
                                + suppliedCount * (Integer.BYTES + WriteVersion.BYTES));
        metadata.putLong(MERGED_WITH_WRITER);
        creationVersion.writeTo(metadata);
        for (int i = 0; i < fieldIds.length; i++) {
            WriteVersion version = latestFieldVersions[i];
            if (version != null) {
                metadata.putInt(fieldIds[i]);
                version.writeTo(metadata);
            }
        }
        value.setField(metadataIndex, metadata.array());
        return result.replace(key, latestSequence, RowKind.INSERT, value);
    }

    @Override
    public boolean requireCopy() {
        return false;
    }

    /** Original writes share a version across all supplied fields. */
    public static byte[] writeMetadata(BitSet suppliedFields, UUID writerId) {
        byte[] bitmap = suppliedFields.toByteArray();
        return ByteBuffer.allocate(Long.BYTES + WRITER_ID_BYTES + bitmap.length)
                .putLong(RAW_WITH_WRITER)
                .putLong(writerId.getMostSignificantBits())
                .putLong(writerId.getLeastSignificantBits())
                .put(bitmap)
                .array();
    }

    private static class WriteVersion implements Comparable<WriteVersion> {

        private static final int BYTES = Long.BYTES + WRITER_ID_BYTES;

        private final long sequence;
        private final UUID writer;

        private WriteVersion(long sequence, UUID writer) {
            this.sequence = sequence;
            this.writer = writer;
        }

        private static WriteVersion read(long sequence, ByteBuffer metadata, boolean versioned) {
            UUID writer =
                    versioned ? new UUID(metadata.getLong(), metadata.getLong()) : LEGACY_WRITER;
            return new WriteVersion(sequence, writer);
        }

        private void writeTo(ByteBuffer metadata) {
            metadata.putLong(sequence)
                    .putLong(writer.getMostSignificantBits())
                    .putLong(writer.getLeastSignificantBits());
        }

        @Override
        public int compareTo(WriteVersion other) {
            int order = Long.compare(sequence, other.sequence);
            // Writers may assign the same sequence to different events. Keep their tie-break
            // independent of the order in which compacted records reach the merge function.
            return order != 0 ? order : writer.compareTo(other.writer);
        }
    }

    public static RowType storageType(RowType rowType) {
        List<DataField> fields = new ArrayList<>(rowType.getFields());
        fields.add(UPDATE_COLUMNS);
        return new RowType(rowType.isNullable(), fields);
    }

    public static KeyValueFieldsExtractor fieldsExtractor() {
        return SparseFieldsExtractor.INSTANCE;
    }

    public static void validate(TableSchema schema, CoreOptions options) {
        checkArgument(!schema.primaryKeys().isEmpty(), "Sparse update requires a primary key.");
        checkArgument(
                !schema.crossPartitionUpdate(),
                "Sparse update requires the primary key to include all partition columns.");
        checkArgument(
                options.bucket() != BucketMode.POSTPONE_BUCKET,
                "Sparse update requires writing directly to real buckets.");
        checkArgument(
                options.sequenceField().isEmpty() && !options.snapshotSequenceOrdering(),
                "Sparse update uses the internal record sequence for ordering.");
        checkArgument(
                options.toMap().keySet().stream()
                        .noneMatch(PartialUpdateMergeFunction::isSequenceGroupOption),
                "Sequence groups are only supported by partial-update.");
        checkArgument(
                options.fieldsDefaultFunc() == null
                        && schema.fieldNames().stream()
                                .noneMatch(name -> options.fieldAggFunc(name) != null),
                "Sparse update does not support field aggregation.");
        checkArgument(
                schema.fields().stream().noneMatch(field -> field.generationExpression() != null),
                "Sparse update does not support generated columns.");
        checkArgument(
                !options.changelogRowDeduplicate(),
                "Sparse update does not support changelog row deduplication.");
        // Expiration examines input rows before omitted fields are merged with stored values.
        checkArgument(
                options.recordLevelExpireTime() == null,
                "Sparse update does not support record-level expiration.");
        checkArgument(
                !schema.fieldNames().contains(UPDATE_COLUMNS.name()),
                "Field name '%s' is reserved by sparse update.",
                UPDATE_COLUMNS.name());
    }

    public static MergeFunctionFactory<KeyValue> factory(RowType rowType) {
        return new Factory(storageType(rowType));
    }

    private enum SparseFieldsExtractor implements KeyValueFieldsExtractor {
        INSTANCE;

        @Override
        public List<DataField> keyFields(TableSchema schema) {
            return PrimaryKeyFieldsExtractor.EXTRACTOR.keyFields(schema);
        }

        @Override
        public List<DataField> valueFields(TableSchema schema) {
            return storageType(schema.logicalRowType()).getFields();
        }
    }

    private static class Factory implements MergeFunctionFactory<KeyValue> {

        private static final long serialVersionUID = 1L;

        private final RowType valueType;

        private Factory(RowType valueType) {
            this.valueType = valueType;
        }

        @Override
        public MergeFunction<KeyValue> create(@Nullable RowType readType) {
            return new SparseUpdateMergeFunction(readType == null ? valueType : readType);
        }

        @Override
        public RowType adjustReadType(RowType readType) {
            return readType.containsField(UPDATE_COLUMNS.id()) ? readType : storageType(readType);
        }
    }
}
