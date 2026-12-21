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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.manifest.IndexManifestEntry;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Table-wide index choices on Data Evolution columns, independent of shard coverage. */
public final class DataEvolutionIndexTypes {

    private DataEvolutionIndexTypes() {}

    static boolean restricted(String type, boolean composite) {
        return CoreOptions.isVectorIndexType(type)
                || (!composite && ("btree".equals(type) || "bitmap".equals(type)));
    }

    private static Map<Integer, Set<String>> types(List<IndexManifestEntry> entries) {
        Map<Integer, Set<String>> types = new HashMap<>();
        for (IndexManifestEntry entry : entries) {
            GlobalIndexMeta meta = entry.indexFile().globalIndexMeta();
            if (meta == null) {
                continue;
            }
            String type = entry.indexFile().indexType().toLowerCase(Locale.ROOT);
            // Centroid extra fields are filters, not additional vector columns.
            if (restricted(type, meta.extraFieldIds() != null && meta.extraFieldIds().length > 0)) {
                types.computeIfAbsent(meta.indexFieldId(), id -> new HashSet<>()).add(type);
            }
        }
        return types;
    }

    static void validateBuild(List<IndexManifestEntry> entries, int fieldId, String type) {
        Set<String> existing = types(entries).getOrDefault(fieldId, Collections.emptySet());
        validate(fieldId, type.toLowerCase(Locale.ROOT), existing, existing);
    }

    /** Compare live definitions after all removals and additions on every publication attempt. */
    public static void validateCommit(
            List<IndexManifestEntry> previous, List<IndexManifestEntry> merged) {
        Map<Integer, Set<String>> after = types(merged);
        after.values().removeIf(types -> types.size() < 2);
        if (after.isEmpty()) {
            return;
        }
        Map<Integer, Set<String>> before = types(previous);
        after.forEach(
                (fieldId, current) -> {
                    Set<String> existing = before.getOrDefault(fieldId, Collections.emptySet());
                    for (String type : current) {
                        validate(fieldId, type, existing, current);
                    }
                });
    }

    private static void validate(
            int fieldId, String type, Set<String> existing, Set<String> current) {
        // Legacy tables may extend or rebuild any existing type, but cannot add another.
        if (existing.contains(type)) {
            return;
        }
        for (String other : current) {
            checkArgument(
                    type.equals(other)
                            || CoreOptions.isVectorIndexType(type)
                                    != CoreOptions.isVectorIndexType(other),
                    "Conflicting Data Evolution global indexes '%s' and '%s' on field %s. "
                            + "Drop the existing index before changing its type.",
                    type,
                    other,
                    fieldId);
        }
    }
}
