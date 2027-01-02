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

import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.ConfigOptions;
import org.apache.paimon.options.MemorySize;

/** Options for the bitmap-backed multivalue global index. */
public class MultiValueGlobalIndexOptions {

    public static final ConfigOption<MemorySize> DICTIONARY_BLOCK_SIZE =
            ConfigOptions.key("multivalue-index.dictionary-block-size")
                    .memoryType()
                    .defaultValue(MemorySize.ofKibiBytes(16))
                    .withDescription("The target dictionary block size for multivalue indexes.");

    public static final ConfigOption<String> COMPRESSION =
            ConfigOptions.key("multivalue-index.compression")
                    .stringType()
                    .defaultValue("none")
                    .withDescription("The compression algorithm for multivalue dictionary blocks.");

    public static final ConfigOption<Integer> COMPRESSION_LEVEL =
            ConfigOptions.key("multivalue-index.compression-level")
                    .intType()
                    .defaultValue(1)
                    .withDescription("The compression level for multivalue dictionary blocks.");

    public static final ConfigOption<String> FIELDS =
            ConfigOptions.key("multivalue-index.fields")
                    .stringType()
                    .defaultValue("")
                    .withDescription("Direct ROW fields to index; required for ARRAY<ROW>.");

    private MultiValueGlobalIndexOptions() {}
}
