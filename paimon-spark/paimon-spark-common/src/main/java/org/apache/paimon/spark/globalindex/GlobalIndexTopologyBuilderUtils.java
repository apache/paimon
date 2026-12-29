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

package org.apache.paimon.spark.globalindex;

import org.apache.paimon.globalindex.CentroidVectorGlobalIndexer;
import org.apache.paimon.options.Options;
import org.apache.paimon.spark.globalindex.sorted.SortedIndexTopoBuilder;

/** Utility class for creating {@link GlobalIndexTopologyBuilder} implementations. */
public class GlobalIndexTopologyBuilderUtils {

    public static GlobalIndexTopologyBuilder createTopoBuilder(String indexType, Options options) {
        return createTopoBuilder(indexType, options, false);
    }

    public static GlobalIndexTopologyBuilder createTopoBuilder(
            String indexType, Options options, boolean compact) {
        if (!compact && CentroidVectorGlobalIndexer.centroidSharding(indexType, options)) {
            return new CentroidGlobalIndexTopoBuilder();
        }
        if (SortedIndexTopoBuilder.supports(indexType)) {
            return new SortedIndexTopoBuilder(compact);
        }
        return new DefaultGlobalIndexTopoBuilder(compact);
    }
}
