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

package org.apache.paimon.globalindex.bitmap;

import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.predicate.And;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.In;
import org.apache.paimon.predicate.IsNotNull;
import org.apache.paimon.predicate.IsNull;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.NotEqual;
import org.apache.paimon.predicate.NotIn;
import org.apache.paimon.predicate.Or;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.TextMatch;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IOFunction;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.apache.paimon.shade.guava30.com.google.common.util.concurrent.MoreExecutors;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.function.BiFunction;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Evaluates scalar predicates in the encoded row-ID space of a centroid batch. */
public final class CentroidScalarIndex {

    private CentroidScalarIndex() {}

    /** Positions for each centroid occupy a separate copy of the source row-ID range. */
    public static long encodeRowId(int centroid, long rowRangeSize, long relativeRowId) {
        return Math.addExact(Math.multiplyExact(centroid, rowRangeSize), relativeRowId);
    }

    /** Returns the encoded positions of all vectors in the range, including null scalar keys. */
    public static RoaringNavigableMap64 rowIds(
            GlobalIndexFileReader files, GlobalIndexIOMeta bitmap, DataField field)
            throws IOException {
        try (BitmapIndexReader reader =
                new BitmapIndexReader(KeySerializer.create(field.type()), files, bitmap, null)) {
            RoaringNavigableMap64 rows = reader.visitIsNull().get().results();
            rows.or(reader.visitIsNotNull().get().results());
            checkState(
                    rows.getLongCardinality() == bitmap.rowCount(),
                    "Centroid bitmap does not cover the range's vectors.");
            return rows;
        }
    }

    public static IOFunction<Integer, RoaringNavigableMap64> filter(
            GlobalIndexFileReader files,
            Map<Integer, ? extends GlobalIndexIOMeta> bitmaps,
            RowType rowType,
            RowType buildType,
            Predicate predicate,
            long rowRangeSize,
            int nlist) {
        return filter(
                files, bitmaps, rowType, buildType, predicate, rowRangeSize, nlist, null, null);
    }

    public static IOFunction<Integer, RoaringNavigableMap64> filter(
            GlobalIndexFileReader files,
            Map<Integer, ? extends GlobalIndexIOMeta> bitmaps,
            RowType rowType,
            RowType buildType,
            Predicate predicate,
            long rowRangeSize,
            int nlist,
            @Nullable GlobalIndexCache cache,
            @Nullable BiFunction<Integer, ExecutorService, GlobalIndexReader> openTextReader) {
        checkArgument(rowRangeSize > 0 && nlist > 0, "Invalid centroid batch range.");
        return new IOFunction<Integer, RoaringNavigableMap64>() {
            private RoaringNavigableMap64 matches;

            @Override
            public RoaringNavigableMap64 apply(Integer centroid) throws IOException {
                if (centroid < 0 || centroid >= nlist || centroid > Long.MAX_VALUE / rowRangeSize) {
                    return new RoaringNavigableMap64();
                }
                long start = encodeRowId(centroid, rowRangeSize, 0);
                long end = start + Math.min(rowRangeSize - 1, Long.MAX_VALUE - start);
                return matches().relativeRange(new Range(start, end));
            }

            private synchronized RoaringNavigableMap64 matches() throws IOException {
                if (matches == null) {
                    RoaringNavigableMap64 rows =
                            match(
                                    files,
                                    bitmaps,
                                    rowType,
                                    buildType,
                                    predicate,
                                    cache,
                                    openTextReader);
                    // Populate the rank cache before probe tasks share the encoded matches.
                    if (rows.getLongCardinality() > 0) {
                        long last = rows.last();
                        checkState(
                                last >= 0 && last / rowRangeSize < nlist,
                                "Invalid centroid scalar index position: %s.",
                                last);
                    }
                    matches = rows;
                }
                return matches;
            }
        };
    }

    private static RoaringNavigableMap64 match(
            GlobalIndexFileReader files,
            Map<Integer, ? extends GlobalIndexIOMeta> bitmaps,
            RowType rowType,
            RowType buildType,
            Predicate predicate,
            @Nullable GlobalIndexCache cache,
            @Nullable BiFunction<Integer, ExecutorService, GlobalIndexReader> openTextReader)
            throws IOException {
        Map<Integer, BitmapIndexReader> readers = new HashMap<>();
        Map<Integer, GlobalIndexReader> textReaders = new HashMap<>();
        // Probes can run on the vector reader's executor while waiting for these matches.
        ExecutorService executor =
                openTextReader == null ? null : MoreExecutors.newDirectExecutorService();
        try {
            return evaluate(
                    predicate,
                    fieldName -> {
                        int fieldId = rowType.getField(fieldName).id();
                        BitmapIndexReader reader = readers.get(fieldId);
                        if (reader == null) {
                            GlobalIndexIOMeta bitmap = bitmaps.get(fieldId);
                            checkState(
                                    bitmap != null,
                                    "Missing centroid bitmap for field %s.",
                                    fieldId);
                            KeySerializer serializer =
                                    KeySerializer.create(buildType.getField(fieldId).type());
                            reader = new BitmapIndexReader(serializer, files, bitmap, cache);
                            readers.put(fieldId, reader);
                        }
                        return reader;
                    },
                    openTextReader == null
                            ? null
                            : leaf -> {
                                int fieldId =
                                        rowType.getField(leaf.fieldRefOptional().get().name()).id();
                                GlobalIndexReader reader =
                                        textReaders.computeIfAbsent(
                                                fieldId, id -> openTextReader.apply(id, executor));
                                return leaf.visit(reader)
                                        .join()
                                        .orElseThrow(
                                                () ->
                                                        new IllegalStateException(
                                                                "Centroid full-text match was declined."))
                                        .results();
                            });
        } finally {
            IOUtils.closeAllQuietly(textReaders.values());
            IOUtils.closeAllQuietly(readers.values());
            if (executor != null) {
                executor.shutdown();
            }
        }
    }

    private static RoaringNavigableMap64 evaluate(
            Predicate predicate,
            IOFunction<String, BitmapIndexReader> openReader,
            @Nullable IOFunction<LeafPredicate, RoaringNavigableMap64> textMatch)
            throws IOException {
        if (predicate instanceof LeafPredicate) {
            LeafPredicate leaf = (LeafPredicate) predicate;
            if (leaf.function() instanceof TextMatch) {
                checkState(textMatch != null, "Missing centroid full-text reader.");
                return textMatch.apply(leaf);
            }
            BitmapIndexReader reader = openReader.apply(leaf.fieldRefOptional().get().name());
            if (Equal.INSTANCE.equals(leaf.function())) {
                return reader.visitEqual(leaf.literals().get(0)).get().results();
            }
            if (NotEqual.INSTANCE.equals(leaf.function())) {
                return reader.visitNotEqual(leaf.literals().get(0)).get().results();
            }
            if (IsNull.INSTANCE.equals(leaf.function())) {
                return reader.visitIsNull().get().results();
            }
            if (IsNotNull.INSTANCE.equals(leaf.function())) {
                return reader.visitIsNotNull().get().results();
            }
            if (NotIn.INSTANCE.equals(leaf.function())) {
                return reader.visitNotIn(leaf.literals()).get().results();
            }
            checkArgument(
                    In.INSTANCE.equals(leaf.function()),
                    "Unsupported centroid bitmap predicate %s.",
                    leaf.function());
            return reader.visitIn(leaf.literals()).get().results();
        }

        checkArgument(
                predicate instanceof CompoundPredicate, "Unsupported centroid scalar predicate.");
        CompoundPredicate compound = (CompoundPredicate) predicate;
        boolean conjunction = And.INSTANCE.equals(compound.function());
        checkArgument(
                conjunction || Or.INSTANCE.equals(compound.function()),
                "Unsupported centroid scalar predicate %s.",
                compound.function());
        Iterator<Predicate> children = compound.children().iterator();
        checkArgument(children.hasNext(), "Centroid scalar lookup requires a predicate.");
        RoaringNavigableMap64 rows = evaluate(children.next(), openReader, textMatch);
        while (children.hasNext() && (!conjunction || !rows.isEmpty())) {
            RoaringNavigableMap64 childRows = evaluate(children.next(), openReader, textMatch);
            if (conjunction) {
                rows.and(childRows);
            } else {
                rows.or(childRows);
            }
        }
        return rows;
    }
}
