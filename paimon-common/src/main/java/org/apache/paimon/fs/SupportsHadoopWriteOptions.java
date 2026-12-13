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

package org.apache.paimon.fs;

import org.apache.paimon.options.OptionsUtils;
import org.apache.paimon.utils.SensitiveConfigUtils;

import java.util.Collections;
import java.util.Locale;
import java.util.Map;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Optional support for table-scoped Hadoop writes without changing a shared catalog FileIO. */
public interface SupportsHadoopWriteOptions {

    String PREFIX = "hadoop.";

    /** Replace the previous overrides with an immutable map of unprefixed Hadoop keys. */
    FileIO withHadoopWriteOptions(Map<String, String> overrides);

    static FileIO apply(FileIO io, Map<String, String> options) {
        if (!(io instanceof SupportsHadoopWriteOptions)) {
            return io;
        }
        Map<String, String> overrides = OptionsUtils.convertToPropertiesPrefixKey(options, PREFIX);
        for (String key : overrides.keySet()) {
            // Table metadata must not select a filesystem implementation or supply credentials.
            String normalized = key.toLowerCase(Locale.ROOT);
            checkArgument(
                    !key.trim().isEmpty()
                            && !normalized.endsWith(".impl")
                            && !normalized.endsWith(".class")
                            && !normalized.startsWith("hadoop.security.")
                            && !SensitiveConfigUtils.isSensitive(key),
                    "Unsupported Hadoop write option: %s",
                    PREFIX + key);
        }
        return ((SupportsHadoopWriteOptions) io)
                .withHadoopWriteOptions(Collections.unmodifiableMap(overrides));
    }
}
