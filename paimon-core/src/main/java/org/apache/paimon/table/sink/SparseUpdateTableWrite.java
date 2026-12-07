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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.paimon.utils.DefaultValueUtils.convertDefaultValue;
import static org.apache.paimon.utils.InternalRowUtils.createFieldGetters;
import static org.apache.paimon.utils.Preconditions.checkArgument;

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
                new WriteProjection(schema, options),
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
    public SinkRecord writeAndReturn(InternalRow row, int bucket, int totalBuckets)
            throws Exception {
        return super.writeAndReturn(projection.expand(row), bucket, totalBuckets);
    }

    private static class WriteProjection {

        private final RowType rowType;
        private final Set<String> routingFields;
        private final UUID writerId = UUID.randomUUID();
        private final KeyValue kv = new KeyValue();
        private final JoinedRow value = new JoinedRow();

        private InternalRow.FieldGetter[] inputGetters;
        private int[] inputToTable;
        private GenericRow expanded;
        private GenericRow metadata;
        private boolean identityProjection;

        private WriteProjection(TableSchema schema, CoreOptions options) {
            rowType = schema.logicalRowType();
            routingFields = new HashSet<>(schema.primaryKeys());
            routingFields.addAll(schema.partitionKeys());
            routingFields.addAll(schema.bucketKeys());
            options.rowkindField().ifPresent(routingFields::add);
            withWriteType(rowType);
        }

        private void withWriteType(RowType inputType) {
            checkArgument(
                    inputType.getFieldNames().containsAll(routingFields),
                    "Sparse write type must contain the key, partition and routing columns %s.",
                    routingFields);
            int[] fieldMapping = new int[inputType.getFieldCount()];
            BitSet suppliedFields = new BitSet();
            List<DataField> inputFields = inputType.getFields();
            for (int i = 0; i < inputFields.size(); i++) {
                DataField supplied = inputFields.get(i);
                int position = rowType.getFieldIndex(supplied.name());
                checkArgument(position >= 0, "Unknown sparse write column '%s'.", supplied.name());
                DataField target = rowType.getFields().get(position);
                checkArgument(
                        supplied.type().equalsIgnoreNullable(target.type()),
                        "Sparse write column '%s' must have type %s.",
                        target.name(),
                        target.type());
                fieldMapping[i] = position;
                suppliedFields.set(target.id());
            }

            GenericRow expandedRow = new GenericRow(rowType.getFieldCount());
            List<DataField> fields = rowType.getFields();
            for (int i = 0; i < fields.size(); i++) {
                DataField field = fields.get(i);
                if (!suppliedFields.get(field.id())) {
                    String defaultValue = field.defaultValue();
                    checkArgument(
                            field.type().isNullable() || defaultValue != null,
                            "Sparse upsert must provide non-null column '%s' without a default.",
                            field.name());
                    if (defaultValue != null) {
                        expandedRow.setField(i, convertDefaultValue(field.type(), defaultValue));
                    }
                }
            }
            inputGetters = createFieldGetters(inputType.getFieldTypes());
            inputToTable = fieldMapping;
            expanded = expandedRow;
            metadata =
                    GenericRow.of(
                            SparseUpdateMergeFunction.writeMetadata(suppliedFields, writerId));
            identityProjection = rowType.getFieldNames().equals(inputType.getFieldNames());
        }

        private InternalRow expand(InternalRow row) {
            checkArgument(
                    row.getFieldCount() == inputToTable.length,
                    "Sparse input row has %s fields but the write type has %s.",
                    row.getFieldCount(),
                    inputToTable.length);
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
            checkArgument(rowKind.isAdd(), "Sparse update supports only upsert records.");
            return kv.replace(record.primaryKey(), rowKind, value.replace(record.row(), metadata));
        }
    }
}
