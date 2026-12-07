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
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.IncrementalSplit;
import org.apache.paimon.table.source.Split;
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
import java.util.function.BooleanSupplier;

import static org.apache.paimon.CoreOptions.ChangelogProducer.FULL_COMPACTION;
import static org.apache.paimon.CoreOptions.ChangelogProducer.LOOKUP;
import static org.apache.paimon.KeyValue.UNKNOWN_SEQUENCE;
import static org.apache.paimon.utils.InternalRowUtils.createFieldGetters;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Merges primary-key upserts by the latest write to each supplied field, including null writes. */
public class SparseUpdateMergeFunction implements MergeFunction<KeyValue> {

    // An earlier draft included a 128-bit writer ID in each version.
    private static final long DRAFT_RAW_WITH_WRITER = -2L;
    private static final long DRAFT_MERGED_WITH_WRITER = -3L;

    // Raw rows store UNKNOWN_SEQUENCE and a bitmap. Merged rows store the creation sequence
    // followed by (field ID, sequence) pairs.
    private static final DataField UPDATE_COLUMNS =
            new DataField(Integer.MAX_VALUE - 6, "_SPARSE_UPDATE", DataTypes.BYTES().notNull());

    private final int metadataIndex;
    private final InternalRow.FieldGetter[] getters;
    private final int[] fieldIds;
    private final Map<Integer, Integer> fieldPositions;
    private final long[] latestFieldSequences;
    private final KeyValue result = new KeyValue();

    private InternalRow key;
    private GenericRow value;
    private long creationSequence;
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
        this.latestFieldSequences = new long[metadataIndex];
        for (int i = 0; i < fields.size(); i++) {
            fieldIds[i] = fields.get(i).id();
            fieldPositions.put(fieldIds[i], i);
        }
    }

    @Override
    public void reset() {
        key = null;
        value = new GenericRow(metadataIndex + 1);
        creationSequence = Long.MAX_VALUE;
        latestSequence = UNKNOWN_SEQUENCE;
        Arrays.fill(latestFieldSequences, UNKNOWN_SEQUENCE);
    }

    @Override
    public void add(KeyValue kv) {
        checkArgument(kv.valueKind().isAdd(), "Sparse update supports only upsert records.");
        key = kv.key();
        latestSequence = Math.max(latestSequence, kv.sequenceNumber());
        InternalRow input = kv.value();
        ByteBuffer metadata = ByteBuffer.wrap(input.getBinary(metadataIndex));
        long header = metadata.getLong();
        boolean original = header == UNKNOWN_SEQUENCE || header == DRAFT_RAW_WITH_WRITER;
        int writerIdBytes =
                header == DRAFT_RAW_WITH_WRITER || header == DRAFT_MERGED_WITH_WRITER
                        ? 2 * Long.BYTES
                        : 0;
        long incomingCreationSequence = header;
        if (original) {
            incomingCreationSequence = kv.sequenceNumber();
        } else if (header == DRAFT_MERGED_WITH_WRITER) {
            incomingCreationSequence = metadata.getLong();
        }
        metadata.position(metadata.position() + writerIdBytes);

        // Unwritten values come from the first upsert's defaults. Keep their original
        // sequence independently of the latest update to the row.
        if (incomingCreationSequence < creationSequence) {
            creationSequence = incomingCreationSequence;
            for (int i = 0; i < fieldIds.length; i++) {
                if (latestFieldSequences[i] == UNKNOWN_SEQUENCE) {
                    value.setField(i, getters[i].getFieldOrNull(input));
                }
            }
        }

        if (original) {
            BitSet suppliedFields = BitSet.valueOf(metadata);
            for (int i = 0; i < fieldIds.length; i++) {
                if (suppliedFields.get(fieldIds[i])) {
                    updateField(input, i, kv.sequenceNumber());
                }
            }
        } else {
            while (metadata.hasRemaining()) {
                Integer position = fieldPositions.get(metadata.getInt());
                long sequence = metadata.getLong();
                metadata.position(metadata.position() + writerIdBytes);
                if (position != null) {
                    updateField(input, position, sequence);
                }
            }
        }
    }

    private void updateField(InternalRow input, int position, long sequence) {
        if (sequence >= latestFieldSequences[position]) {
            latestFieldSequences[position] = sequence;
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
        for (long sequence : latestFieldSequences) {
            if (sequence != UNKNOWN_SEQUENCE) {
                suppliedCount++;
            }
        }
        ByteBuffer metadata =
                ByteBuffer.allocate(Long.BYTES + suppliedCount * (Integer.BYTES + Long.BYTES));
        metadata.putLong(creationSequence);
        for (int i = 0; i < fieldIds.length; i++) {
            if (latestFieldSequences[i] != UNKNOWN_SEQUENCE) {
                metadata.putInt(fieldIds[i]).putLong(latestFieldSequences[i]);
            }
        }
        value.setField(metadataIndex, metadata.array());
        return result.replace(key, latestSequence, RowKind.INSERT, value);
    }

    @Override
    public boolean requireCopy() {
        return false;
    }

    /** Original writes share one sequence across all supplied fields. */
    public static byte[] writeMetadata(BitSet suppliedFields) {
        byte[] bitmap = suppliedFields.toByteArray();
        return ByteBuffer.allocate(Long.BYTES + bitmap.length)
                .putLong(UNKNOWN_SEQUENCE)
                .put(bitmap)
                .array();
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

    public static void validateIncrementalRead(CoreOptions options, Split split) {
        if (split instanceof IncrementalSplit) {
            if (!((IncrementalSplit) split).isStreaming()) {
                // A snapshot diff drops shared files that can contain omitted values.
                throw new UnsupportedOperationException(
                        "Sparse update does not support snapshot diff reads.");
            }
            if (options.toConfiguration().get(CoreOptions.STREAM_SCAN_MODE)
                    == CoreOptions.StreamScanMode.FILE_MONITOR) {
                throw new UnsupportedOperationException(
                        "Sparse update does not support reading file changes as rows.");
            }
        }
        if (!(split instanceof DataSplit) || !((DataSplit) split).isStreaming()) {
            return;
        }
        CoreOptions.ChangelogProducer producer = options.changelogProducer();
        // L0 append and input changelog files can contain raw patches from earlier commits.
        if ((producer != LOOKUP && producer != FULL_COMPACTION)
                || ((DataSplit) split).dataFiles().stream().anyMatch(file -> file.level() == 0)) {
            throw new UnsupportedOperationException(
                    "Sparse update incremental reads require changelog files produced by 'lookup' or 'full-compaction'.");
        }
    }

    public static void validatePointQuery(CoreOptions options) {
        if (options.mergeEngine() == CoreOptions.MergeEngine.SPARSE_UPDATE) {
            throw new UnsupportedOperationException(
                    "Point queries do not support 'merge-engine' = 'sparse-update'.");
        }
    }

    public static boolean usesLookupCompaction(CoreOptions options) {
        return options.needLookup() && options.changelogProducer() != FULL_COMPACTION;
    }

    public static void validateLookupTransition(
            CoreOptions previous, CoreOptions next, BooleanSupplier hasData) {
        if (previous.mergeEngine() == CoreOptions.MergeEngine.SPARSE_UPDATE
                && usesLookupCompaction(previous) != usesLookupCompaction(next)
                && hasData.getAsBoolean()) {
            // Lookup compaction assumes the nearest compacted row contains all earlier values.
            throw new UnsupportedOperationException(
                    "Cannot change the lookup compaction mode of an existing sparse-update table.");
        }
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
