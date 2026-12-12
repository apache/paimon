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

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.TableQueryAuthResult;
import org.apache.paimon.globalindex.VectorIndexUtils;
import org.apache.paimon.options.VectorIndexOptions;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.VectorDistanceRange;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.InnerTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.Pair;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.paimon.partition.PartitionPredicate.splitPartitionPredicatesAndDataPredicates;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/** Implementation for {@link VectorSearchBuilder}. */
public class VectorSearchBuilderImpl implements VectorSearchBuilder {

    private static final long serialVersionUID = 1L;

    protected final FileStoreTable table;

    protected PartitionPredicate partitionFilter;
    protected Predicate filter;
    protected int limit;
    private boolean limitSet;
    protected DataField vectorColumn;
    protected float[] vector;
    @Nullable protected float[][] multiVector;
    protected Map<String, String> options = new HashMap<>();
    @Nullable private Snapshot pinnedSnapshot;

    public VectorSearchBuilderImpl(InnerTable table) {
        this.table = (FileStoreTable) table;
    }

    @Override
    public VectorSearchBuilder withPartitionFilter(PartitionPredicate partitionFilter) {
        addPartitionFilter(partitionFilter);
        return this;
    }

    @Override
    public VectorSearchBuilder withFilter(Predicate predicate) {
        Pair<Optional<PartitionPredicate>, List<Predicate>> pair =
                splitPartitionPredicatesAndDataPredicates(
                        predicate, table.rowType(), table.partitionKeys());
        if (pair.getLeft().isPresent()) {
            addPartitionFilter(pair.getLeft().get());
        }
        if (!pair.getRight().isEmpty()) {
            Predicate dataFilter = PredicateBuilder.and(pair.getRight());
            if (this.filter == null) {
                this.filter = dataFilter;
            } else {
                this.filter = PredicateBuilder.and(this.filter, dataFilter);
            }
        }
        return this;
    }

    private void addPartitionFilter(PartitionPredicate partitionFilter) {
        if (partitionFilter == null) {
            return;
        }
        if (this.partitionFilter == null) {
            this.partitionFilter = partitionFilter;
        } else {
            this.partitionFilter =
                    PartitionPredicate.and(Arrays.asList(this.partitionFilter, partitionFilter));
        }
    }

    @Override
    public VectorSearchBuilder withLimit(int limit) {
        this.limit = limit;
        this.limitSet = true;
        return this;
    }

    @Override
    public VectorSearchBuilder withVectorColumn(String name) {
        this.vectorColumn = table.rowType().getField(name);
        return this;
    }

    @Override
    public VectorSearchBuilder withVector(float[] vector) {
        this.multiVector = null;
        this.vector = vector;
        return this;
    }

    @Override
    public VectorSearchBuilder withMultiVector(float[][] vectors) {
        this.multiVector = VectorIndexUtils.copyAndValidateQuery(vectors);
        this.vector = multiVector[0];
        return this;
    }

    @Override
    public VectorSearchBuilder withOptions(Map<String, String> options) {
        if (options != null) {
            this.options.putAll(options);
        }
        return this;
    }

    @Override
    public VectorSearchBuilder withOption(String key, String value) {
        this.options.put(key, value);
        return this;
    }

    @Override
    public VectorScan newVectorScan() {
        validateSearch();
        if (isPrimaryKeyVectorSearch()) {
            return new PrimaryKeyVectorScan(
                    table, vectorColumn.id(), partitionFilter, filter, pinnedSnapshot);
        }
        return new DataEvolutionVectorScan(
                table, partitionFilter, filter, vectorColumn, options, pinnedSnapshot);
    }

    @Override
    public VectorRead newVectorRead() {
        validateSearch();
        checkNotNull(vector, "vector must be set via withVector()");
        if (isPrimaryKeyVectorSearch()) {
            return new PrimaryKeyVectorRead(table, vectorColumn, vector, limit, options, filter);
        }
        return new DataEvolutionVectorRead(
                table, partitionFilter, filter, limit, vectorColumn, vector, options, multiVector);
    }

    protected boolean isPrimaryKeyVectorSearch() {
        return !table.schema().primaryKeys().isEmpty()
                && vectorColumn != null
                && VectorIndexOptions.columns(table.coreOptions().toConfiguration())
                        .contains(vectorColumn.name());
    }

    @Override
    public VectorRangeRead newVectorRangeRead(VectorDistanceRange distanceRange) {
        validateRangeSearch(distanceRange);
        checkArgument(
                table.coreOptions().dataEvolutionEnabled(),
                "Vector range search requires a Data Evolution table.");
        return new VectorRangeRead(
                table,
                vectorColumn,
                distanceRange,
                limitSet ? limit : 0,
                options,
                partitionFilter,
                filter,
                pinnedSnapshot);
    }

    @Override
    public PrimaryKeyVectorRangeRead newPrimaryKeyVectorRangeRead(
            VectorDistanceRange distanceRange) {
        validateRangeSearch(distanceRange);
        checkArgument(
                isPrimaryKeyVectorSearch(),
                "Primary-key vector range search requires a configured primary-key vector index.");
        return new PrimaryKeyVectorRangeRead(
                table,
                vectorColumn,
                distanceRange,
                limit,
                options,
                partitionFilter,
                filter,
                pinnedSnapshot);
    }

    private void validateRangeSearch(VectorDistanceRange distanceRange) {
        validateSearch();
        checkArgument(
                !limitSet || limit > 0, "withLimit() must be positive for vector range search.");
        checkArgument(
                vector == null && multiVector == null,
                "Pass query vectors to searchBatch() or searchTopK(); do not set withVector() or withMultiVector().");
        checkNotNull(distanceRange, "Vector distance range must be set.");
        checkNotNull(vectorColumn, "Vector column must be set via withVectorColumn()");
        checkArgument(
                !VectorIndexUtils.isMultiVector(vectorColumn.type()),
                "Vector range search requires a single-vector column.");
        checkArgument(
                !(table instanceof FallbackReadFileStoreTable),
                "Vector range search does not support branch fallback reads.");
    }

    public VectorSearchBuilderImpl withSnapshot(Snapshot snapshot) {
        this.pinnedSnapshot = snapshot;
        return this;
    }

    protected void validateSearch() {
        rejectUnderQueryAuth();
        if (vectorColumn != null) {
            VectorIndexUtils.validateVectorColumn(vectorColumn);
        }
        if (multiVector != null
                && (!table.coreOptions().dataEvolutionEnabled()
                        || vectorColumn == null
                        || !VectorIndexUtils.isMultiVector(vectorColumn.type()))) {
            throw new IllegalArgumentException(
                    "A query matrix requires a multivector column on a Data Evolution table.");
        }
    }

    protected void rejectUnderQueryAuth() {
        TableQueryAuthResult.rejectSearchUnderQueryAuth(table);
    }
}
