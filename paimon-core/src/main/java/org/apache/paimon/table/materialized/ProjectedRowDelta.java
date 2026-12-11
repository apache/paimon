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

package org.apache.paimon.table.materialized;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.Projection;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ProjectedRow;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.apache.paimon.table.SpecialFields.rowTypeWithRowId;
import static org.apache.paimon.utils.InternalRowUtils.createNullCheckingFieldGetter;

/** Computes signed multiplicities for the projected values of changed source rows. */
final class ProjectedRowDelta {

    private static final int ROW_OVERHEAD_BYTES = 128;

    private final Map<BinaryRow, Long> counts = new HashMap<>();
    private long bytes;

    static Optional<Map<BinaryRow, Long>> compute(
            FileStoreTable before,
            FileStoreTable after,
            RowType inputType,
            RowType outputType,
            List<Range> ranges,
            @Nullable Predicate scanPredicate,
            Projection projection,
            long budget)
            throws Exception {
        // Serialized BLOB references may need the reader that produced them.
        if (containsBlob(outputType)) {
            return Optional.empty();
        }
        ProjectedRowDelta delta = new ProjectedRowDelta();
        RowType readType = rowTypeWithRowId(inputType);
        int rowId = inputType.getFieldCount();
        ProjectedRow input = ProjectedRow.from(inputType, readType);
        InternalRowSerializer beforeSerializer = new InternalRowSerializer(outputType);
        InternalRowSerializer afterSerializer = new InternalRowSerializer(outputType);
        try (RecordReaderIterator<InternalRow> oldRows =
                        open(before, readType, ranges, scanPredicate);
                RecordReaderIterator<InternalRow> newRows =
                        open(after, readType, ranges, scanPredicate)) {
            InternalRow old = next(oldRows);
            InternalRow updated = next(newRows);
            while (old != null || updated != null) {
                long oldId = old == null ? Long.MAX_VALUE : old.getLong(rowId);
                long newId = updated == null ? Long.MAX_VALUE : updated.getLong(rowId);
                boolean takeOld = old != null && oldId <= newId;
                boolean takeNew = updated != null && newId <= oldId;
                BinaryRow removed =
                        takeOld ? project(old, input, projection, beforeSerializer) : null;
                BinaryRow inserted =
                        takeNew ? project(updated, input, projection, afterSerializer) : null;
                if (!Objects.equals(removed, inserted)) {
                    delta.add(removed, -1);
                    delta.add(inserted, 1);
                    if (delta.bytes > budget) {
                        return Optional.empty();
                    }
                }
                if (takeOld) {
                    old = next(oldRows);
                }
                if (takeNew) {
                    updated = next(newRows);
                }
            }
        }
        return Optional.of(delta.counts);
    }

    private static boolean containsBlob(DataType type) {
        switch (type.getTypeRoot()) {
            case BLOB:
                return true;
            case ARRAY:
            case MAP:
            case MULTISET:
            case ROW:
            case VECTOR:
                return DataTypeChecks.getNestedTypes(type).stream()
                        .anyMatch(ProjectedRowDelta::containsBlob);
            default:
                return false;
        }
    }

    private static RecordReaderIterator<InternalRow> open(
            FileStoreTable table,
            RowType type,
            List<Range> ranges,
            @Nullable Predicate scanPredicate)
            throws IOException {
        List<Split> splits =
                DataEvolutionMaterializedTableRefresh.newSourceScan(table, type, scanPredicate)
                        .withRowRanges(ranges)
                        .plan()
                        .splits();
        return new RecordReaderIterator<>(
                table.newRead()
                        .withReadType(type)
                        .createReader(
                                RowIdAlignedMaterialization.orderedSourceSplits(splits, ranges)));
    }

    @Nullable
    private static InternalRow next(RecordReaderIterator<InternalRow> rows) {
        return rows.hasNext() ? rows.next() : null;
    }

    @Nullable
    private static BinaryRow project(
            InternalRow row,
            ProjectedRow input,
            Projection projection,
            InternalRowSerializer serializer) {
        InternalRow result = projection.project(input.replaceRow(row));
        if (result == null) {
            return null;
        }
        // A projection can reuse its result across invocations.
        return result instanceof BinaryRow
                ? ((BinaryRow) result).copy()
                : serializer.toBinaryRow(result);
    }

    private void add(@Nullable BinaryRow value, long change) {
        if (value == null) {
            return;
        }
        long footprint = (long) value.getSizeInBytes() + ROW_OVERHEAD_BYTES;
        Long existing = counts.get(value);
        if (existing == null) {
            counts.put(value.copy(), change);
            bytes += footprint;
        } else if (existing == -change) {
            counts.remove(value);
            bytes -= footprint;
        } else {
            counts.put(value, existing + change);
        }
    }

    /** Conjoins necessary filters for projected columns with a small set of deletion values. */
    @Nullable
    static Predicate deleteFilter(RowType type, Set<BinaryRow> values, int limit) {
        return deleteFilter(type, type, values, limit);
    }

    @Nullable
    static Predicate deleteFilter(
            RowType tableType, RowType keyType, Set<BinaryRow> values, int limit) {
        List<Integer> fields = new ArrayList<>();
        for (int field = 0; field < keyType.getFieldCount(); field++) {
            if (supportsFileComparison(keyType.getTypeAt(field))) {
                fields.add(field);
            }
        }
        if (fields.isEmpty() || values.isEmpty()) {
            return null;
        }
        List<Integer> targetFields = new ArrayList<>(fields.size());
        for (int field : fields) {
            targetFields.add(tableType.getFieldIndex(keyType.getFieldNames().get(field)));
        }
        PredicateBuilder builder = new PredicateBuilder(tableType);
        // Small composite batches can prune the exact tuples, including NULL key components.
        if (fields.size() > 1 && values.size() <= 256 / fields.size()) {
            List<InternalRow.FieldGetter> getters = new ArrayList<>(fields.size());
            for (int field : fields) {
                getters.add(createNullCheckingFieldGetter(keyType.getTypeAt(field), field));
            }
            List<Predicate> tuples = new ArrayList<>(values.size());
            for (BinaryRow row : values) {
                List<Predicate> parts = new ArrayList<>(fields.size());
                for (int i = 0; i < fields.size(); i++) {
                    Object literal = getters.get(i).getFieldOrNull(row);
                    int index = targetFields.get(i);
                    parts.add(
                            literal == null
                                    ? builder.isNull(index)
                                    : builder.equal(index, literal));
                }
                tuples.add(PredicateBuilder.and(parts));
            }
            return PredicateBuilder.or(tuples);
        }
        List<Predicate> filters = new ArrayList<>();
        for (int i = 0; i < fields.size(); i++) {
            Predicate filter =
                    valuesFilter(
                            builder, targetFields.get(i), keyType, fields.get(i), values, limit);
            if (filter != null) {
                filters.add(filter);
            }
        }
        return filters.isEmpty() ? null : PredicateBuilder.and(filters);
    }

    static boolean supportsFileComparison(DataType type) {
        // String and floating-point statistics can change the stored comparison bounds.
        switch (type.getTypeRoot()) {
            case BOOLEAN:
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
            case DECIMAL:
            case DATE:
                return true;
            default:
                return false;
        }
    }

    @Nullable
    private static Predicate valuesFilter(
            PredicateBuilder builder,
            int targetField,
            RowType type,
            int field,
            Set<BinaryRow> values,
            int limit) {
        InternalRow.FieldGetter getter =
                createNullCheckingFieldGetter(type.getTypeAt(field), field);
        Set<Object> literals = new HashSet<>();
        for (BinaryRow row : values) {
            literals.add(getter.getFieldOrNull(row));
            if (literals.size() > limit) {
                return null;
            }
        }
        boolean includesNull = literals.remove(null);
        if (literals.isEmpty()) {
            return builder.isNull(targetField);
        }
        Predicate in = builder.in(targetField, new ArrayList<>(literals));
        return includesNull ? PredicateBuilder.or(in, builder.isNull(targetField)) : in;
    }
}
