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

import org.apache.paimon.utils.IOFunction;
import org.apache.paimon.utils.RoaringNavigableMap64;

/** Reader that can apply an exact, range-relative row-ID filter before opening each shard. */
public interface CentroidShardFilterReader extends GlobalIndexReader {

    default void withShardFilter(IOFunction<Integer, RoaringNavigableMap64> filter) {
        withShardFileFilter(shard -> shard.localRowIds(filter.apply(shard.centroid())));
    }

    /** Applies a filter in each physical shard's local row IDs. */
    void withShardFileFilter(IOFunction<CentroidIndexFile, RoaringNavigableMap64> filter);
}
