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

package org.apache.paimon.operation;

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.codegen.CodeGenUtils;
import org.apache.paimon.codegen.RecordComparator;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.memory.MemorySegment;
import org.apache.paimon.predicate.Between;
import org.apache.paimon.predicate.CompareUtils;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.GreaterOrEqual;
import org.apache.paimon.predicate.GreaterThan;
import org.apache.paimon.predicate.LeafFunction;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.LessOrEqual;
import org.apache.paimon.predicate.LessThan;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Filters key-value data files by comparing lexicographic primary-key prefix bounds extracted from
 * a key predicate against each file's ascending {@code [minKey, maxKey]} tuple bounds.
 *
 * <p>Per-column {@code keyStats} loses cross-column correlation on composite primary keys, so
 * boundary files spanning multiple leading-key prefixes can pass column-wise checks even when no
 * key in {@code [minKey, maxKey]} can match the query tuple. Comparing the composite prefix tuple
 * directly against {@code [minKey, maxKey]} prunes those false-positive files.
 */
@ThreadSafe
final class KeyTupleFilter {

    private final long schemaId;
    private final int trimmedPkCount;
    private final int[] prefixCheckFields;
    private final InternalRow lowerBound;
    private final boolean lowerInclusive;
    private final RecordComparator lowerComparator;
    private final InternalRow upperBound;
    private final boolean upperInclusive;
    private final RecordComparator upperComparator;

    private KeyTupleFilter(
            long schemaId,
            int trimmedPkCount,
            int[] prefixCheckFields,
            InternalRow lowerBound,
            boolean lowerInclusive,
            RecordComparator lowerComparator,
            InternalRow upperBound,
            boolean upperInclusive,
            RecordComparator upperComparator) {
        this.schemaId = schemaId;
        this.trimmedPkCount = trimmedPkCount;
        this.prefixCheckFields = prefixCheckFields;
        this.lowerBound = lowerBound;
        this.lowerInclusive = lowerInclusive;
        this.lowerComparator = lowerComparator;
        this.upperBound = upperBound;
        this.upperInclusive = upperInclusive;
        this.upperComparator = upperComparator;
    }

    /**
     * Builds a {@link KeyTupleFilter} from a key predicate mapped onto {@code
     * schema.trimmedPrimaryKeys()}.
     *
     * <p>Extracts a contiguous leading equality prefix {@code k_0 = v_0 AND ... AND k_{p-1} =
     * v_{p-1}} from top-level AND conjuncts, optionally followed by range bounds ({@code >}, {@code
     * >=}, {@code <}, {@code <=}, {@code BETWEEN}) on {@code k_p}. Returns {@code null} unless at
     * least two leading primary-key columns are constrained, where tuple comparison sharpens
     * per-column {@code keyStats}.
     */
    @Nullable
    static KeyTupleFilter create(@Nullable Predicate keyFilter, @Nullable TableSchema schema) {
        if (keyFilter == null || schema == null) {
            return null;
        }
        List<DataField> pkFields = schema.trimmedPrimaryKeysFields();
        int trimmedPkCount = pkFields.size();
        if (trimmedPkCount < 2) {
            return null;
        }

        Object[] equalValues = new Object[trimmedPkCount];
        Bound[] lowerBounds = new Bound[trimmedPkCount];
        Bound[] upperBounds = new Bound[trimmedPkCount];

        for (Predicate conjunct : PredicateBuilder.splitAnd(keyFilter)) {
            if (!(conjunct instanceof LeafPredicate)) {
                continue;
            }
            LeafPredicate leaf = (LeafPredicate) conjunct;
            Optional<FieldRef> fieldRefOpt = leaf.fieldRefOptional();
            if (!fieldRefOpt.isPresent()) {
                continue;
            }
            FieldRef fieldRef = fieldRefOpt.get();
            int idx = fieldRef.index();
            if (idx < 0 || idx >= trimmedPkCount) {
                continue;
            }
            DataType colType = pkFields.get(idx).type();
            if (!isSupportedKeyType(colType) || !isCompatibleFieldType(fieldRef.type(), colType)) {
                continue;
            }
            List<Object> literals = leaf.literals();
            if (literals == null || literals.isEmpty()) {
                continue;
            }
            LeafFunction fn = leaf.function();
            if (fn.equals(Equal.INSTANCE)) {
                if (literals.size() == 1 && isCompatibleLiteral(colType, literals.get(0))) {
                    if (equalValues[idx] == null) {
                        equalValues[idx] = normalizeLiteral(literals.get(0));
                    }
                }
            } else if (fn.equals(GreaterThan.INSTANCE)) {
                if (literals.size() == 1 && isCompatibleLiteral(colType, literals.get(0))) {
                    lowerBounds[idx] =
                            tighterLower(
                                    colType,
                                    lowerBounds[idx],
                                    new Bound(normalizeLiteral(literals.get(0)), false));
                }
            } else if (fn.equals(GreaterOrEqual.INSTANCE)) {
                if (literals.size() == 1 && isCompatibleLiteral(colType, literals.get(0))) {
                    lowerBounds[idx] =
                            tighterLower(
                                    colType,
                                    lowerBounds[idx],
                                    new Bound(normalizeLiteral(literals.get(0)), true));
                }
            } else if (fn.equals(LessThan.INSTANCE)) {
                if (literals.size() == 1 && isCompatibleLiteral(colType, literals.get(0))) {
                    upperBounds[idx] =
                            tighterUpper(
                                    colType,
                                    upperBounds[idx],
                                    new Bound(normalizeLiteral(literals.get(0)), false));
                }
            } else if (fn.equals(LessOrEqual.INSTANCE)) {
                if (literals.size() == 1 && isCompatibleLiteral(colType, literals.get(0))) {
                    upperBounds[idx] =
                            tighterUpper(
                                    colType,
                                    upperBounds[idx],
                                    new Bound(normalizeLiteral(literals.get(0)), true));
                }
            } else if (fn.equals(Between.INSTANCE)) {
                if (literals.size() == 2
                        && isCompatibleLiteral(colType, literals.get(0))
                        && isCompatibleLiteral(colType, literals.get(1))) {
                    lowerBounds[idx] =
                            tighterLower(
                                    colType,
                                    lowerBounds[idx],
                                    new Bound(normalizeLiteral(literals.get(0)), true));
                    upperBounds[idx] =
                            tighterUpper(
                                    colType,
                                    upperBounds[idx],
                                    new Bound(normalizeLiteral(literals.get(1)), true));
                }
            }
        }

        int eqPrefixLen = 0;
        while (eqPrefixLen < trimmedPkCount && equalValues[eqPrefixLen] != null) {
            eqPrefixLen++;
        }
        if (eqPrefixLen == 0) {
            return null;
        }

        Bound trailingLower = eqPrefixLen < trimmedPkCount ? lowerBounds[eqPrefixLen] : null;
        Bound trailingUpper = eqPrefixLen < trimmedPkCount ? upperBounds[eqPrefixLen] : null;
        boolean hasTrailingRange = trailingLower != null || trailingUpper != null;
        int effectivePrefixLen = hasTrailingRange ? eqPrefixLen + 1 : eqPrefixLen;
        if (effectivePrefixLen < 2) {
            return null;
        }

        List<DataType> prefixTypes = new ArrayList<>(effectivePrefixLen);
        int[] prefixCheckFields = new int[effectivePrefixLen];
        for (int i = 0; i < effectivePrefixLen; i++) {
            prefixTypes.add(pkFields.get(i).type());
            prefixCheckFields[i] = i;
        }

        if (!hasTrailingRange) {
            GenericRow eqTuple = buildTuple(equalValues, eqPrefixLen, null);
            RecordComparator comparator = CodeGenUtils.newRecordComparator(prefixTypes);
            return new KeyTupleFilter(
                    schema.id(),
                    trimmedPkCount,
                    prefixCheckFields,
                    eqTuple,
                    true,
                    comparator,
                    eqTuple,
                    true,
                    comparator);
        }

        RecordComparator rangeComparator = CodeGenUtils.newRecordComparator(prefixTypes);
        if (trailingLower != null && trailingUpper != null) {
            GenericRow lowerTuple = buildTuple(equalValues, eqPrefixLen, trailingLower.value);
            GenericRow upperTuple = buildTuple(equalValues, eqPrefixLen, trailingUpper.value);
            return new KeyTupleFilter(
                    schema.id(),
                    trimmedPkCount,
                    prefixCheckFields,
                    lowerTuple,
                    trailingLower.inclusive,
                    rangeComparator,
                    upperTuple,
                    trailingUpper.inclusive,
                    rangeComparator);
        }

        GenericRow eqTuple = buildTuple(equalValues, eqPrefixLen, null);
        RecordComparator eqComparator =
                CodeGenUtils.newRecordComparator(prefixTypes.subList(0, eqPrefixLen));
        if (trailingLower != null) {
            GenericRow lowerTuple = buildTuple(equalValues, eqPrefixLen, trailingLower.value);
            return new KeyTupleFilter(
                    schema.id(),
                    trimmedPkCount,
                    prefixCheckFields,
                    lowerTuple,
                    trailingLower.inclusive,
                    rangeComparator,
                    eqTuple,
                    true,
                    eqComparator);
        } else {
            GenericRow upperTuple = buildTuple(equalValues, eqPrefixLen, trailingUpper.value);
            return new KeyTupleFilter(
                    schema.id(),
                    trimmedPkCount,
                    prefixCheckFields,
                    eqTuple,
                    true,
                    eqComparator,
                    upperTuple,
                    trailingUpper.inclusive,
                    rangeComparator);
        }
    }

    /**
     * Returns {@code true} if {@code entry} may contain rows matching the target key prefix bounds,
     * or {@code false} if {@code entry} can be safely pruned using its {@code [minKey, maxKey]}
     * bounds.
     */
    boolean test(@Nullable ManifestEntry entry) {
        // Negative virtual buckets (e.g. BucketMode.POSTPONE_BUCKET = -2) are not key-sorted; their
        // minKey/maxKey reflect only the first and last written rows rather than range bounds.
        if (entry == null || entry.bucket() < 0) {
            return true;
        }
        DataFileMeta file = entry.file();
        // Require matching schemaId so evolved primary-key layouts are never compared with the
        // current schema's comparator. Also skip files carrying explicit writeCols (such as copied
        // files rebound to a target schema whose source physical key or clustering order may
        // differ from the current primary key order; native primary-key writers leave writeCols
        // null).
        if (file == null || file.schemaId() != schemaId || file.writeCols() != null) {
            return true;
        }
        BinaryRow minKey = file.minKey();
        BinaryRow maxKey = file.maxKey();
        if (!isValidKeyRow(minKey) || !isValidKeyRow(maxKey)) {
            return true;
        }
        if (minKey.anyNull(prefixCheckFields) || maxKey.anyNull(prefixCheckFields)) {
            return true;
        }
        int lowerCmp = lowerComparator.compare(lowerBound, maxKey);
        if (lowerInclusive ? lowerCmp > 0 : lowerCmp >= 0) {
            return false;
        }
        int upperCmp = upperComparator.compare(upperBound, minKey);
        return upperInclusive ? upperCmp >= 0 : upperCmp > 0;
    }

    @VisibleForTesting
    int effectivePrefixLength() {
        return prefixCheckFields.length;
    }

    private boolean isValidKeyRow(@Nullable BinaryRow row) {
        if (row == null || row.getFieldCount() != trimmedPkCount) {
            return false;
        }
        MemorySegment[] segments = row.getSegments();
        return segments != null
                && segments.length > 0
                && segments[0] != null
                && row.getOffset() >= 0
                && row.getSizeInBytes() >= row.getFixedLengthPartSize();
    }

    private static GenericRow buildTuple(
            Object[] equalValues, int eqPrefixLen, @Nullable Object trailingValue) {
        int size = trailingValue == null ? eqPrefixLen : eqPrefixLen + 1;
        GenericRow row = new GenericRow(size);
        for (int i = 0; i < eqPrefixLen; i++) {
            row.setField(i, equalValues[i]);
        }
        if (trailingValue != null) {
            row.setField(eqPrefixLen, trailingValue);
        }
        return row;
    }

    private static Bound tighterLower(DataType type, @Nullable Bound existing, Bound candidate) {
        if (existing == null) {
            return candidate;
        }
        int cmp = CompareUtils.compareLiteral(type, candidate.value, existing.value);
        if (cmp > 0) {
            return candidate;
        }
        if (cmp == 0 && !candidate.inclusive && existing.inclusive) {
            return candidate;
        }
        return existing;
    }

    private static Bound tighterUpper(DataType type, @Nullable Bound existing, Bound candidate) {
        if (existing == null) {
            return candidate;
        }
        int cmp = CompareUtils.compareLiteral(type, candidate.value, existing.value);
        if (cmp < 0) {
            return candidate;
        }
        if (cmp == 0 && !candidate.inclusive && existing.inclusive) {
            return candidate;
        }
        return existing;
    }

    private static boolean isSupportedKeyType(DataType type) {
        switch (type.getTypeRoot()) {
            case BOOLEAN:
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case CHAR:
            case VARCHAR:
            case BINARY:
            case VARBINARY:
            case DECIMAL:
            case DATE:
            case TIME_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return true;
            default:
                return false;
        }
    }

    private static boolean isCompatibleFieldType(DataType refType, DataType pkType) {
        DataTypeRoot refRoot = refType.getTypeRoot();
        DataTypeRoot pkRoot = pkType.getTypeRoot();
        if (refRoot == pkRoot) {
            return true;
        }
        if ((refRoot == DataTypeRoot.CHAR || refRoot == DataTypeRoot.VARCHAR)
                && (pkRoot == DataTypeRoot.CHAR || pkRoot == DataTypeRoot.VARCHAR)) {
            return true;
        }
        return (refRoot == DataTypeRoot.BINARY || refRoot == DataTypeRoot.VARBINARY)
                && (pkRoot == DataTypeRoot.BINARY || pkRoot == DataTypeRoot.VARBINARY);
    }

    private static boolean isCompatibleLiteral(DataType pkType, @Nullable Object literal) {
        return literal != null && InternalRow.getDataClass(pkType).isInstance(literal);
    }

    private static Object normalizeLiteral(Object literal) {
        if (literal instanceof BinaryString) {
            return ((BinaryString) literal).copy();
        }
        if (literal instanceof byte[]) {
            return ((byte[]) literal).clone();
        }
        if (literal instanceof Decimal) {
            // Materialize cached BigDecimal before publishing across scan threads.
            ((Decimal) literal).toBigDecimal();
        }
        return literal;
    }

    private static final class Bound {

        private final Object value;
        private final boolean inclusive;

        private Bound(Object value, boolean inclusive) {
            this.value = value;
            this.inclusive = inclusive;
        }
    }
}
