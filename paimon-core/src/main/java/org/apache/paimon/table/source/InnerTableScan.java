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

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.metrics.MetricRegistry;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/** Inner {@link TableScan} contains filter push down. */
public interface InnerTableScan extends TableScan {

    InnerTableScan withFilter(Predicate predicate);

    default InnerTableScan withReadType(@Nullable RowType readType) {
        return this;
    }

    /** Hints at the number of readers available for split planning. */
    default InnerTableScan withParallelism(int parallelism) {
        return this;
    }

    default InnerTableScan withLimit(long limit) {
        return this;
    }

    default InnerTableScan withPartitionFilter(Map<String, String> partitionSpec) {
        return this;
    }

    default InnerTableScan withPartitionsFilter(List<Map<String, String>> partitions) {
        return this;
    }

    default InnerTableScan withPartitionFilter(List<BinaryRow> partitions) {
        return this;
    }

    default InnerTableScan withPartitionFilter(PartitionPredicate partitionPredicate) {
        return this;
    }

    /**
     * Replaces the physical partition filter with one generated solely for internal scan planning.
     *
     * <p>Internal filters select the inputs needed to execute a query, such as missing fallback
     * partitions or chain snapshot anchors. The new filter is not intersected with the existing
     * physical partition filter.
     *
     * <p>Existing user-filter authorization requirements are preserved. Columns referenced only by
     * this internal filter are not added to authorization.
     *
     * <p>Use {@link #withPartitionFilter(PartitionPredicate)} for user query conditions, including
     * those rewritten or pushed down during planning. Internal filters require explicit support
     * from the implementation; the default implementation throws {@link
     * UnsupportedOperationException}.
     *
     * @param partitionPredicate the replacement physical partition filter
     * @return this scan
     * @throws UnsupportedOperationException if internal partition filtering is not supported
     */
    default InnerTableScan withInternalPartitionFilter(PartitionPredicate partitionPredicate) {
        throw new UnsupportedOperationException("Internal partition filters are not supported");
    }

    default InnerTableScan withPartitionFilter(Predicate predicate) {
        return this;
    }

    default InnerTableScan withRowRanges(List<Range> rowRanges) {
        return this;
    }

    default InnerTableScan withRowRangeIndex(RowRangeIndex rowRangeIndex) {
        return this;
    }

    @Override
    default InnerTableScan withGlobalIndexResult(GlobalIndexResult globalIndexResult) {
        return this;
    }

    default InnerTableScan withBucket(int bucket) {
        return this;
    }

    default InnerTableScan withBucketFilter(Filter<Integer> bucketFilter) {
        return this;
    }

    default InnerTableScan withLevelFilter(Filter<Integer> levelFilter) {
        return this;
    }

    @Override
    default InnerTableScan withMetricRegistry(MetricRegistry metricRegistry) {
        // do nothing, should implement this if need
        return this;
    }

    default InnerTableScan withTopN(TopN topN) {
        return this;
    }

    default InnerTableScan dropStats() {
        // do nothing, should implement this if need
        return this;
    }

    @Nullable
    default String readProtectionTagName() {
        return null;
    }

    /** All temporary tags to release after reading the planned splits. */
    default List<String> readProtectionTagNames() {
        String tag = readProtectionTagName();
        return tag == null ? Collections.emptyList() : Collections.singletonList(tag);
    }
}
