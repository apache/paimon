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

package org.apache.paimon.table.sink;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.JoinedRow;
import org.apache.paimon.mergetree.compact.SparseUpdateMergeFunction;
import org.apache.paimon.operation.FileStoreWrite;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.RowKindFilter;

import javax.annotation.Nullable;

import java.util.BitSet;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.paimon.utils.DefaultValueUtils.convertDefaultValue;
import static org.apache.paimon.utils.InternalRowUtils.createFieldGetters;

/** Adapts a writer's projected input schema to the sparse update storage schema. */
public class SparseUpdateTableWrite extends TableWriteImpl<KeyValue> {

    private final WriteProjection projection;

    public SparseUpdateTableWrite(
            TableSchema schema,
            CoreOptions options,
            FileStoreWrite<KeyValue> write,
            Function<RowType, KeyAndBucketExtractor<InternalRow>> keyAndBucketExtractorFactory,
            @Nullable RowKindGenerator rowKindGenerator) {
        this(
                new WriteProjection(schema.logicalRowType()),
                write,
                keyAndBucketExtractorFactory,
                rowKindGenerator,
                RowKindFilter.of(options));
    }

    private SparseUpdateTableWrite(
            WriteProjection projection,
            FileStoreWrite<KeyValue> write,
            Function<RowType, KeyAndBucketExtractor<InternalRow>> keyAndBucketExtractorFactory,
            @Nullable RowKindGenerator rowKindGenerator,
            @Nullable RowKindFilter rowKindFilter) {
        // The projection supplies defaults only for omitted fields. The common writer must
        // see explicit nulls as they were written.
        super(
                projection.rowType.copy(
                        projection.rowType.getFields().stream()
                                .map(field -> field.newDefaultValue(null))
                                .collect(Collectors.toList())),
                write,
                keyAndBucketExtractorFactory,
                projection::toKeyValue,
                rowKindGenerator,
                rowKindFilter);
        this.projection = projection;
    }

    @Override
    public SparseUpdateTableWrite withWriteType(RowType writeType) {
        projection.withWriteType(writeType);
        return this;
    }

    @Override
    public BinaryRow getPartition(InternalRow row) {
        return super.getPartition(projection.expand(row));
    }

    @Override
    public int getBucket(InternalRow row) {
        return super.getBucket(projection.expand(row));
    }

    @Nullable
    @Override
    public SinkRecord writeAndReturn(InternalRow row, int bucket) throws Exception {
        return super.writeAndReturn(projection.expand(row), bucket);
    }

    @Nullable
    @Override
    public SinkRecord writeAndReturn(InternalRow row, PartitionBucketMapping partitionBucketMapping)
            throws Exception {
        return super.writeAndReturn(projection.expand(row), partitionBucketMapping);
    }

    @Nullable
    @Override
    public SinkRecord writeAndReturn(InternalRow row, int bucket, int totalBuckets)
            throws Exception {
        return super.writeAndReturn(projection.expand(row), bucket, totalBuckets);
    }

    private static class WriteProjection {

        private final RowType rowType;
        private final KeyValue kv = new KeyValue();
        private final JoinedRow value = new JoinedRow();

        private InternalRow.FieldGetter[] inputGetters;
        private int[] inputToTable;
        private GenericRow expanded;
        private GenericRow metadata;
        private boolean identityProjection;

        private WriteProjection(RowType rowType) {
            this.rowType = rowType;
            withWriteType(rowType);
        }

        private void withWriteType(RowType inputType) {
            int[] fieldMapping = new int[inputType.getFieldCount()];
            BitSet suppliedFields = new BitSet();
            List<String> inputNames = inputType.getFieldNames();
            for (int i = 0; i < inputNames.size(); i++) {
                int position = rowType.getFieldIndex(inputNames.get(i));
                fieldMapping[i] = position;
                suppliedFields.set(rowType.getFields().get(position).id());
            }

            GenericRow expandedRow = new GenericRow(rowType.getFieldCount());
            List<DataField> fields = rowType.getFields();
            for (int i = 0; i < fields.size(); i++) {
                DataField field = fields.get(i);
                String defaultValue = field.defaultValue();
                if (defaultValue != null && !suppliedFields.get(field.id())) {
                    expandedRow.setField(i, convertDefaultValue(field.type(), defaultValue));
                }
            }
            inputGetters = createFieldGetters(inputType.getFieldTypes());
            inputToTable = fieldMapping;
            expanded = expandedRow;
            metadata = GenericRow.of(SparseUpdateMergeFunction.writeMetadata(suppliedFields));
            identityProjection = rowType.getFieldNames().equals(inputNames);
        }

        private InternalRow expand(InternalRow row) {
            if (identityProjection) {
                return row;
            }
            expanded.setRowKind(row.getRowKind());
            for (int i = 0; i < inputToTable.length; i++) {
                expanded.setField(inputToTable[i], inputGetters[i].getFieldOrNull(row));
            }
            return expanded;
        }

        private KeyValue toKeyValue(SinkRecord record, RowKind rowKind) {
            return kv.replace(record.primaryKey(), rowKind, value.replace(record.row(), metadata));
        }
    }
}
