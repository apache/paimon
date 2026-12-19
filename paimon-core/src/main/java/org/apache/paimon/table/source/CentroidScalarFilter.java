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

package org.apache.paimon.table.source;

import org.apache.paimon.globalindex.CentroidIndexFile;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.GlobalIndexEvaluator;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexerFactory;
import org.apache.paimon.globalindex.GlobalIndexerFactoryUtils;
import org.apache.paimon.globalindex.bitmap.CentroidScalarIndex;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.predicate.And;
import org.apache.paimon.predicate.CompoundFunction;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.In;
import org.apache.paimon.predicate.IsNotNull;
import org.apache.paimon.predicate.IsNull;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.NotEqual;
import org.apache.paimon.predicate.NotIn;
import org.apache.paimon.predicate.Or;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.TextMatch;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IOFunction;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.apache.paimon.shade.guava30.com.google.common.util.concurrent.MoreExecutors;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;

import static org.apache.paimon.utils.Preconditions.checkState;

/** Binds an exact predicate to the scalar index files within a vector split. */
final class CentroidScalarFilter {

    private CentroidScalarFilter() {}

    @Nullable
    static IOFunction<CentroidIndexFile, RoaringNavigableMap64> create(
            FileStoreTable table,
            @Nullable Predicate filter,
            List<IndexFileMeta> files,
            Map<Long, RowType> buildSchemas) {
        if (filter == null || files.isEmpty()) {
            return null;
        }
        GlobalIndexMeta meta = files.get(0).globalIndexMeta();
        if (!CentroidIndexMeta.hasScalarFields(meta)) {
            return null;
        }
        int[] extraFieldIds = meta.extraFieldIds();
        RowType rowType = table.rowType();
        List<LeafPredicate> leaves = new ArrayList<>();
        Predicate predicate = bind(filter, rowType, extraFieldIds, leaves);
        if (predicate == null) {
            return null;
        }

        IndexPathFactory paths = table.store().pathFactory().globalIndexFileFactory();
        Map<Long, Batch> batches = new HashMap<>();
        Set<Integer> fullTextFields = new HashSet<>();
        int nlist = -1;
        for (IndexFileMeta file : files) {
            checkState(
                    Arrays.equals(extraFieldIds, file.globalIndexMeta().extraFieldIds()),
                    "Mixed centroid scalar fields.");
            CentroidIndexFile entry = (CentroidIndexFile) CentroidIndexMeta.file(file, paths);
            if (entry.routingModel()) {
                checkState(nlist == -1, "Multiple centroid routing models.");
                nlist = entry.nlist();
                continue;
            }
            if (CentroidIndexMeta.isEmptyFullTextIndex(file)) {
                continue;
            }
            long size = entry.rowRangeSize();
            Batch batch = batches.computeIfAbsent(entry.rowIdOffset(), offset -> new Batch(size));
            checkState(batch.size == size, "Mixed centroid batch sizes.");
            if (entry.scalarIndex()) {
                if (TextMatch.INDEX_TYPE.equals(entry.scalarIndexType())) {
                    fullTextFields.add(entry.fieldId());
                }
                checkState(
                        batch.indexes.put(entry.fieldId(), entry) == null,
                        "Duplicate centroid scalar index for field %s.",
                        entry.fieldId());
                long schemaId = DataEvolutionIndexSourceMeta.fromIndexFile(file).sourceSchemaId();
                checkState(schemaId >= 0, "Missing centroid scalar index build schema.");
                checkState(
                        batch.schemaId == -1 || batch.schemaId == schemaId,
                        "Mixed centroid scalar index schemas.");
                batch.schemaId = schemaId;
            } else {
                batch.vectorCount = Math.addExact(batch.vectorCount, entry.rowCount());
            }
        }
        checkState(nlist >= 0, "Missing centroid routing model.");
        if (batches.isEmpty()) {
            return null;
        }
        for (LeafPredicate leaf : leaves) {
            int fieldId = rowType.getField(leaf.fieldRefOptional().get().name()).id();
            if (fullTextFields.contains(fieldId) != (leaf.function() instanceof TextMatch)) {
                return null;
            }
        }
        GlobalIndexerFactory textFactory =
                leaves.stream().anyMatch(leaf -> leaf.function() instanceof TextMatch)
                        ? GlobalIndexerFactoryUtils.load(TextMatch.INDEX_TYPE)
                        : null;
        Map<Long, IOFunction<Integer, RoaringNavigableMap64>> filters = new HashMap<>();
        int centroidCount = nlist;
        GlobalIndexFileReader indexFiles = file -> table.fileIO().newInputStream(file.filePath());
        for (Map.Entry<Long, Batch> entry : batches.entrySet()) {
            Batch batch = entry.getValue();
            checkState(
                    batch.vectorCount > 0 && batch.indexes.size() == extraFieldIds.length,
                    "Centroid scalar index files do not cover the extra fields.");
            for (int fieldId : extraFieldIds) {
                CentroidIndexFile index = batch.indexes.get(fieldId);
                checkState(index != null, "Missing centroid scalar index for field %s.", fieldId);
                checkState(
                        index.rowCount() == batch.vectorCount,
                        "Centroid scalar index row count differs from the batch vector count.");
                checkState(
                        fullTextFields.contains(fieldId)
                                == TextMatch.INDEX_TYPE.equals(index.scalarIndexType()),
                        "Unexpected centroid scalar index type for field %s.",
                        fieldId);
            }
            RowType buildType =
                    batch.schemaId == table.schema().id()
                            ? rowType
                            : buildSchemas.computeIfAbsent(
                                    batch.schemaId,
                                    id -> table.schemaManager().schema(id).logicalRowType());
            for (LeafPredicate leaf : leaves) {
                DataField field = rowType.getField(leaf.fieldRefOptional().get().name());
                if (!buildType.containsField(field.id())
                        || !field.type()
                                .equalsIgnoreNullable(buildType.getField(field.id()).type())) {
                    return null;
                }
                if (textFactory != null
                        && leaf.function() instanceof TextMatch
                        && !textFactory.supportsTextMatch(
                                batch.indexes.get(field.id()), leaf.literals().get(1).toString())) {
                    return null;
                }
            }
            filters.put(
                    entry.getKey(),
                    CentroidScalarIndex.filter(
                            indexFiles,
                            batch.indexes,
                            rowType,
                            buildType,
                            predicate,
                            batch.size,
                            nlist,
                            table.globalIndexCache(),
                            textFactory == null
                                    ? null
                                    : leaf ->
                                            textMatches(
                                                    table,
                                                    indexFiles,
                                                    batch,
                                                    buildType,
                                                    centroidCount,
                                                    leaf,
                                                    textFactory)));
        }
        return shard -> filters.get(shard.rowIdOffset()).apply(shard.centroid());
    }

    private static RoaringNavigableMap64 textMatches(
            FileStoreTable table,
            GlobalIndexFileReader files,
            Batch batch,
            RowType buildType,
            int centroidCount,
            LeafPredicate leaf,
            GlobalIndexerFactory factory)
            throws IOException {
        DataField field =
                buildType.getField(
                        table.rowType().getField(leaf.fieldRefOptional().get().name()).id());
        CentroidIndexFile index = batch.indexes.get(field.id());
        long encodedRangeSize =
                batch.size > Long.MAX_VALUE / centroidCount
                        ? Long.MAX_VALUE
                        : batch.size * centroidCount;
        // Probe tasks can already be running on the vector reader's executor.
        ExecutorService executor = MoreExecutors.newDirectExecutorService();
        try (GlobalIndexReader reader =
                factory.createForRead(
                                Collections.singletonList(field),
                                table.coreOptions().toConfiguration())
                        .createReader(
                                files,
                                Collections.singletonList(index),
                                encodedRangeSize,
                                null,
                                executor)) {
            return leaf.visit(reader)
                    .join()
                    .orElseThrow(
                            () ->
                                    new IllegalStateException(
                                            "Centroid full-text match was declined."))
                    .results();
        } finally {
            executor.shutdown();
        }
    }

    private static class Batch {
        final long size;
        final Map<Integer, CentroidIndexFile> indexes = new HashMap<>();
        long vectorCount;
        long schemaId = -1;

        Batch(long size) {
            this.size = size;
        }
    }

    @Nullable
    private static Predicate bind(
            Predicate predicate, RowType rowType, int[] extraFieldIds, List<LeafPredicate> leaves) {
        if (predicate instanceof CompoundPredicate) {
            CompoundFunction function = ((CompoundPredicate) predicate).function();
            List<Predicate> children;
            if (Or.INSTANCE.equals(function)) {
                children = PredicateBuilder.splitOr(predicate);
            } else if (And.INSTANCE.equals(function)) {
                children = PredicateBuilder.splitAnd(predicate);
            } else {
                return null;
            }
            if (children.isEmpty()) {
                return null;
            }
            GlobalIndexEvaluator.combineInPredicates(function, children, ignored -> true);
            List<Predicate> boundChildren = new ArrayList<>(children.size());
            for (Predicate child : children) {
                Predicate bound = bind(child, rowType, extraFieldIds, leaves);
                if (bound == null) {
                    return null;
                }
                boundChildren.add(bound);
            }
            return boundChildren.size() == 1
                    ? boundChildren.get(0)
                    : new CompoundPredicate(function, boundChildren);
        }
        if (!(predicate instanceof LeafPredicate)) {
            return null;
        }
        LeafPredicate leaf = (LeafPredicate) predicate;
        Optional<FieldRef> fieldRef = leaf.fieldRefOptional();
        if (!fieldRef.isPresent()
                || (!Equal.INSTANCE.equals(leaf.function())
                        && !NotEqual.INSTANCE.equals(leaf.function())
                        && !In.INSTANCE.equals(leaf.function())
                        && !NotIn.INSTANCE.equals(leaf.function())
                        && !IsNotNull.INSTANCE.equals(leaf.function())
                        && !IsNull.INSTANCE.equals(leaf.function())
                        && !(leaf.function() instanceof TextMatch))
                || !rowType.containsField(fieldRef.get().name())) {
            return null;
        }
        DataField field = rowType.getField(fieldRef.get().name());
        if (!field.type().equalsIgnoreNullable(fieldRef.get().type())
                || Arrays.stream(extraFieldIds).noneMatch(id -> id == field.id())) {
            return null;
        }
        leaves.add(leaf);
        return leaf;
    }
}
