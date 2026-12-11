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

package org.apache.paimon.globalindex.rtree;

import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.ConfigOptions;
import org.apache.paimon.options.MemorySize;

/** Options for immutable, partitioned XY R-tree indexes. */
public class RTreeIndexOptions {

    public static final ConfigOption<Long> RECORDS_PER_FILE =
            ConfigOptions.key("rtree-index.records-per-file")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "Maximum number of source rows per R-tree build shard and index file. "
                                    + "Falls back to sorted-index.records-per-file.");

    public static final ConfigOption<MemorySize> BLOCK_SIZE =
            ConfigOptions.key("rtree-index.block-size")
                    .memoryType()
                    .defaultValue(MemorySize.ofKibiBytes(64))
                    .withDescription("Maximum size in bytes of a tree block.");

    public static final ConfigOption<MemorySize> CACHE_SIZE =
            ConfigOptions.key("rtree-index.cache-size")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(128))
                    .withDescription("The cache size to use for the R-tree index.");

    public static final ConfigOption<Double> HIGH_PRIORITY_POOL_RATIO =
            ConfigOptions.key("rtree-index.high-priority-pool-ratio")
                    .doubleType()
                    .defaultValue(0.1)
                    .withDescription("The high priority pool ratio for the R-tree index.");
}
