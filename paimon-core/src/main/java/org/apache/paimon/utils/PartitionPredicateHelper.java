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

package org.apache.paimon.utils;

import org.apache.paimon.casting.CastExecutor;
import org.apache.paimon.casting.CastExecutors;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Between;
import org.apache.paimon.predicate.Contains;
import org.apache.paimon.predicate.EndsWith;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.GreaterOrEqual;
import org.apache.paimon.predicate.GreaterThan;
import org.apache.paimon.predicate.In;
import org.apache.paimon.predicate.LeafFunction;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.LessOrEqual;
import org.apache.paimon.predicate.LessThan;
import org.apache.paimon.predicate.Like;
import org.apache.paimon.predicate.NotBetween;
import org.apache.paimon.predicate.NotContains;
import org.apache.paimon.predicate.NotEndsWith;
import org.apache.paimon.predicate.NotEqual;
import org.apache.paimon.predicate.NotIn;
import org.apache.paimon.predicate.NotLike;
import org.apache.paimon.predicate.NotStartsWith;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.StartsWith;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.table.system.BucketsTable;
import org.apache.paimon.table.system.FileIndexesTable;
import org.apache.paimon.table.system.FileKeyRangesTable;
import org.apache.paimon.table.system.FilesTable;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Helper for applying partition predicate pushdown in system tables (BucketsTable, FilesTable,
 * FileKeyRangesTable).
 */
public class PartitionPredicateHelper {

    public static boolean applyPartitionFilter(
            SnapshotReader snapshotReader,
            List<LeafPredicate> partitionPredicates,
            FileStoreTable table) {
        if (partitionPredicates.isEmpty()) {
            return true;
        }

        RowType partitionType = table.schema().logicalPartitionType();
        List<String> partitionKeys = partitionType.getFieldNames();
        String defaultPartValue = table.coreOptions().partitionDefaultName();
        List<PartitionPredicate> filters = new ArrayList<>();
        for (LeafPredicate predicate : partitionPredicates) {
            if (!(predicate.function() instanceof In)
                    && predicate.literals().stream().anyMatch(Objects::isNull)) {
                return false;
            }

            if (partitionType.getFieldCount() == 0
                    || !isPartitionComparison(predicate.function())) {
                filters.add(new FormattedPartitionPredicate(partitionType, predicate));
                continue;
            }

            Predicate filter =
                    toPartitionPredicate(predicate, partitionKeys, partitionType, defaultPartValue);
            if (filter == null) {
                return false;
            }
            filters.add(PartitionPredicate.fromPredicate(partitionType, filter));
        }

        // Each call replaces the previous filter. Combine all predicates before applying them.
        PartitionPredicate filter = PartitionPredicate.and(filters);
        if (partitionType.getFieldCount() == 0) {
            // An unpartitioned table always displays "{}".
            return filter.test(BinaryRow.EMPTY_ROW);
        }
        snapshotReader.withPartitionFilter(filter);
        return true;
    }

    /**
     * SQL compares the displayed partition string. A range on the underlying partition keys can
     * prune matching rows before the engine evaluates its residual filter.
     */
    public static boolean hasSystemTablePartitionRange(Table table, Predicate predicate) {
        if (!(table instanceof FilesTable
                || table instanceof BucketsTable
                || table instanceof FileKeyRangesTable
                || table instanceof FileIndexesTable)) {
            return false;
        }
        return extractPartitionPredicates(predicate).stream()
                .anyMatch(leaf -> isPartitionRange(leaf.function()));
    }

    public static List<LeafPredicate> extractPartitionPredicates(Predicate predicate) {
        return PredicateBuilder.splitAnd(predicate).stream()
                .map(PartitionPredicateHelper::asPartitionPredicate)
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
    }

    public static boolean isPartitionPredicate(Predicate predicate) {
        return asPartitionPredicate(predicate) != null;
    }

    @Nullable
    private static LeafPredicate asPartitionPredicate(Predicate predicate) {
        if (predicate instanceof LeafPredicate) {
            LeafPredicate leaf = (LeafPredicate) predicate;
            return isPartitionLeaf(leaf) ? leaf : null;
        }

        // PredicateBuilder expands short IN lists into an OR of equalities.
        List<Predicate> terms = PredicateBuilder.splitOr(predicate);
        if (terms.isEmpty()) {
            return null;
        }
        List<Object> literals = new ArrayList<>(terms.size());
        for (Predicate term : terms) {
            if (!(term instanceof LeafPredicate)) {
                return null;
            }
            LeafPredicate leaf = (LeafPredicate) term;
            if (!(leaf.function() instanceof Equal) || !isPartitionLeaf(leaf)) {
                return null;
            }
            literals.add(leaf.literals().get(0));
        }
        return new LeafPredicate(((LeafPredicate) terms.get(0)).transform(), In.INSTANCE, literals);
    }

    private static boolean isPartitionLeaf(LeafPredicate leaf) {
        if (!leaf.fieldRefOptional().filter(ref -> "partition".equals(ref.name())).isPresent()) {
            return false;
        }
        LeafFunction function = leaf.function();
        return isPartitionComparison(function)
                || function instanceof Like
                || function instanceof NotLike
                || function instanceof StartsWith
                || function instanceof NotStartsWith
                || function instanceof EndsWith
                || function instanceof NotEndsWith
                || function instanceof Contains
                || function instanceof NotContains;
    }

    public static boolean isPartitionComparison(LeafFunction function) {
        return function instanceof Equal
                || function instanceof NotEqual
                || function instanceof In
                || function instanceof NotIn
                || isPartitionRange(function);
    }

    private static boolean isPartitionRange(LeafFunction function) {
        return function instanceof LessThan
                || function instanceof LessOrEqual
                || function instanceof GreaterThan
                || function instanceof GreaterOrEqual
                || function instanceof Between
                || function instanceof NotBetween;
    }

    @Nullable
    private static Predicate toPartitionPredicate(
            LeafPredicate partitionPredicate,
            List<String> partitionKeys,
            RowType partitionType,
            @Nullable String defaultPartValue) {
        LeafFunction function = partitionPredicate.function();
        // A single-key NOT IN can use the native predicate without expanding its literals.
        boolean singleKeyNotIn = function instanceof NotIn && partitionKeys.size() == 1;
        if (isPartitionRange(function) || singleKeyNotIn) {
            return comparePartitionKeys(
                    partitionPredicate, partitionKeys, partitionType, defaultPartValue);
        }

        PredicateBuilder builder = new PredicateBuilder(partitionType);
        List<Predicate> matches = new ArrayList<>();
        boolean negate = function instanceof NotEqual || function instanceof NotIn;
        for (Object literal : partitionPredicate.literals()) {
            if (literal == null) {
                if (negate) {
                    return null;
                }
                continue;
            }
            Map<String, String> spec = parsePartitionSpec(literal.toString(), partitionKeys);
            if (spec == null) {
                // A tuple with the wrong number of keys cannot match a partition.
                continue;
            }

            List<Predicate> keys = new ArrayList<>();
            for (int i = 0; i < partitionKeys.size(); i++) {
                String text = spec.get(partitionKeys.get(i));
                DataType type = partitionType.getTypeAt(i);
                Object value = partitionValue(text, type, defaultPartValue);
                keys.add(value == null ? builder.isNull(i) : builder.equal(i, value));
            }
            matches.add(PredicateBuilder.and(keys));
        }

        if (matches.isEmpty()) {
            return negate ? PredicateBuilder.alwaysTrue() : null;
        }
        // Negate the complete match. A partition can share a key with an excluded tuple.
        Predicate match = PredicateBuilder.or(matches);
        return negate ? match.negate().get() : match;
    }

    @Nullable
    private static Predicate comparePartitionKeys(
            LeafPredicate predicate,
            List<String> partitionKeys,
            RowType partitionType,
            @Nullable String defaultPartValue) {
        // Compare each partition key in its own type, including both bounds of BETWEEN.
        List<Map<String, String>> specs = new ArrayList<>();
        for (Object literal : predicate.literals()) {
            if (literal == null) {
                return null;
            }
            Map<String, String> spec = parsePartitionSpec(literal.toString(), partitionKeys);
            if (spec == null) {
                return null;
            }
            specs.add(spec);
        }

        LeafFunction function = predicate.function();
        List<Predicate> predicates = new ArrayList<>();
        for (int i = 0; i < partitionKeys.size(); i++) {
            String key = partitionKeys.get(i);
            DataType type = partitionType.getTypeAt(i);
            List<Object> literals = new ArrayList<>();
            for (Map<String, String> spec : specs) {
                literals.add(partitionValue(spec.get(key), type, defaultPartValue));
            }
            predicates.add(new LeafPredicate(function, type, i, key, literals));
        }
        // BETWEEN requires every key to be in range. One key outside suffices for NOT BETWEEN.
        return function instanceof NotBetween
                ? PredicateBuilder.or(predicates)
                : PredicateBuilder.and(predicates);
    }

    @Nullable
    private static Object partitionValue(
            String text, DataType type, @Nullable String defaultPartValue) {
        // The displayed null marker is also a valid string partition value.
        if (text.equals(defaultPartValue)
                || ("null".equals(text)
                        && !type.is(DataTypeFamily.CHARACTER_STRING)
                        && !type.is(DataTypeFamily.BINARY_STRING))) {
            return null;
        }
        return TypeUtils.castFromString(text, type);
    }

    @Nullable
    public static LinkedHashMap<String, String> parsePartitionSpec(
            String partitionStr, List<String> partitionKeys) {
        if (partitionStr.startsWith("{")) {
            partitionStr = partitionStr.substring(1);
        }
        if (partitionStr.endsWith("}")) {
            partitionStr = partitionStr.substring(0, partitionStr.length() - 1);
        }
        String[] partFields =
                partitionKeys.size() == 1
                        ? new String[] {partitionStr}
                        : partitionStr.split(", ", -1);
        if (partitionKeys.size() != partFields.length) {
            return null;
        }
        LinkedHashMap<String, String> partSpec = new LinkedHashMap<>();
        for (int i = 0; i < partitionKeys.size(); i++) {
            partSpec.put(partitionKeys.get(i), partFields[i]);
        }
        return partSpec;
    }

    private static class FormattedPartitionPredicate implements PartitionPredicate {

        private static final long serialVersionUID = 1L;

        private final RowType partitionType;
        private final LeafFunction function;
        private final List<Object> literals;
        private transient volatile CastExecutor<InternalRow, BinaryString> cast;

        private FormattedPartitionPredicate(RowType partitionType, LeafPredicate predicate) {
            this.partitionType = partitionType;
            this.function = predicate.function();
            this.literals = new ArrayList<>();
            for (Object literal : predicate.literals()) {
                literals.add(
                        literal instanceof String
                                ? BinaryString.fromString((String) literal)
                                : literal);
            }
        }

        @Override
        public boolean test(BinaryRow partition) {
            return function.test(DataTypes.STRING(), format(partition), literals);
        }

        @Override
        public boolean test(
                long rowCount,
                InternalRow minValues,
                InternalRow maxValues,
                InternalArray nullCounts) {
            int fields = partitionType.getFieldCount();
            if (!(minValues instanceof BinaryRow)
                    || minValues.getFieldCount() != fields
                    || maxValues.getFieldCount() != fields
                    || nullCounts.size() != fields) {
                return true;
            }
            for (int i = 0; i < fields; i++) {
                if (minValues.isNullAt(i)
                        || maxValues.isNullAt(i)
                        || nullCounts.isNullAt(i)
                        || nullCounts.getLong(i) != 0) {
                    return true;
                }
            }
            // Only evaluate the formatted partition when the statistics identify one value.
            if (minValues.equals(maxValues)) {
                return test((BinaryRow) minValues);
            }
            if (fields != 1
                    || !(function instanceof StartsWith)
                    || !partitionType.getTypeAt(0).is(DataTypeFamily.CHARACTER_STRING)) {
                return true;
            }
            return testStringPrefix(rowCount, minValues.getString(0), maxValues.getString(0));
        }

        private boolean testStringPrefix(long rowCount, BinaryString min, BinaryString max) {
            String prefix = literals.get(0).toString();
            if (!prefix.startsWith("{")) {
                return prefix.isEmpty();
            }

            // The prefix "{a}" matches keys starting with "a}" and the key "a" itself.
            BinaryString keyPrefix = BinaryString.fromString(prefix.substring(1));
            if (StartsWith.INSTANCE.test(DataTypes.STRING(), rowCount, min, max, 0L, keyPrefix)) {
                return true;
            }
            if (!prefix.endsWith("}")) {
                return false;
            }
            BinaryString key = BinaryString.fromString(prefix.substring(1, prefix.length() - 1));
            return min.compareTo(key) <= 0 && max.compareTo(key) >= 0;
        }

        @SuppressWarnings("unchecked")
        private BinaryString format(InternalRow partition) {
            if (cast == null) {
                cast =
                        (CastExecutor<InternalRow, BinaryString>)
                                CastExecutors.resolveToString(partitionType);
            }
            return cast.cast(partition);
        }
    }
}
