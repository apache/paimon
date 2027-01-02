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

package org.apache.paimon.globalindex;

import javax.annotation.Nullable;

/** A centroid index usable by an engine that distributes routed queries across tasks. */
public interface CentroidBatchIndexReader extends GlobalIndexReader {

    String CENTROID_NPROBE = "centroid.nprobe";

    /**
     * Selects the existing shards for one query using an explicit probe count. Empty shards still
     * count towards the probe budget; only their reads are omitted.
     */
    int[] route(float[] vector, int nprobe);

    /**
     * Opens one logical centroid, including any appended files, without repeating the coarse
     * search. The caller owns the returned reader and closes it after the last batch, before
     * closing this reader. Batches may reuse the same include-row bitmap. Treat it as read-only for
     * the lifetime of the shard reader, since it can cache the serialized file-local filters.
     */
    @Nullable
    GlobalIndexReader openCentroidShard(int centroidId);
}
