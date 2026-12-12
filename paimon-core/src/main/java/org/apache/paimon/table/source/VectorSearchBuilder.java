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

import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.VectorDistanceRange;

import java.io.Serializable;
import java.util.Map;

/** Builder to build vector search. */
public interface VectorSearchBuilder extends Serializable {

    /** Push partition filters. */
    VectorSearchBuilder withPartitionFilter(PartitionPredicate partitionPredicate);

    /** Push pre-filter for vector search. */
    VectorSearchBuilder withFilter(Predicate predicate);

    /** The top k results to return. */
    VectorSearchBuilder withLimit(int limit);

    /** The vector column to search. */
    VectorSearchBuilder withVectorColumn(String name);

    /** The vector to search. */
    VectorSearchBuilder withVector(float[] vector);

    /** Rank each multivector row once using the sum of its best cosine matches. */
    default VectorSearchBuilder withMultiVector(float[][] vectors) {
        throw new UnsupportedOperationException(
                "Multivector queries are not supported by this builder.");
    }

    /** Option for vector indexes. */
    default VectorSearchBuilder withOption(String key, String value) {
        throw new UnsupportedOperationException(
                getClass().getName() + " does not support vector options.");
    }

    /** Options for vector indexes. */
    default VectorSearchBuilder withOptions(Map<String, String> options) {
        throw new UnsupportedOperationException(
                getClass().getName() + " does not support vector options.");
    }

    /** Create vector scan to scan index files. */
    VectorScan newVectorScan();

    /** Create vector read to read index files. */
    VectorRead newVectorRead();

    /**
     * Creates a Data Evolution read for rows within the inclusive distance range. Distances are
     * squared L2, one minus cosine similarity, or negative inner product, depending on the index
     * metric. Quantized indexes use estimated distances. Search options can restrict probing.
     *
     * <p>Pass query vectors at execution time. Use {@link VectorRangeRead#searchBatch} for uncapped
     * streaming reads or set a positive {@link #withLimit(int)} and use {@link
     * VectorRangeRead#searchTopK} to select the best matches per query across all tasks.
     */
    default VectorRangeRead newVectorRangeRead(VectorDistanceRange distanceRange) {
        throw new UnsupportedOperationException("This table does not support vector range search.");
    }

    /**
     * Creates a range read for a configured primary-key vector column. Pass the queries to {@link
     * PrimaryKeyVectorRangeRead#searchBatch} or set {@link #withLimit(int)} and use {@link
     * PrimaryKeyVectorRangeRead#searchTopK}. Results identify physical file positions.
     */
    default PrimaryKeyVectorRangeRead newPrimaryKeyVectorRangeRead(
            VectorDistanceRange distanceRange) {
        throw new UnsupportedOperationException(
                "This table does not support primary-key vector range search.");
    }

    /** Execute vector index search in local. */
    default GlobalIndexResult executeLocal() {
        return newVectorRead().read(newVectorScan().scan());
    }
}
