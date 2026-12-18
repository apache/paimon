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

package org.apache.paimon.table;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataField;

import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableSetMultimap;
import org.apache.paimon.shade.guava30.com.google.common.collect.Sets;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction.isSequenceGroupOption;
import static org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction.sequenceGroupOrderingFields;
import static org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction.sequenceGroupProtectedFields;

/**
 * Tracks the partial-update sequence group options restored for a historical read after a column
 * rename. A later table copy can undo these changes before switching schemas.
 */
final class HistoricalSequenceGroups implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final List<String> AGGREGATION_OPTIONS =
            Arrays.asList(
                    CoreOptions.AGG_FUNCTION,
                    CoreOptions.IGNORE_RETRACT,
                    CoreOptions.SUM_FAIL_ON_OVERFLOW,
                    CoreOptions.PRODUCT_FAIL_ON_OVERFLOW,
                    CoreOptions.DISTINCT,
                    CoreOptions.LIST_AGG_DELIMITER,
                    CoreOptions.MERGE_MAP_TS_FIELD,
                    CoreOptions.MERGE_MAP_OVERWRITE_ON_EQUAL_TS,
                    CoreOptions.NESTED_KEY,
                    CoreOptions.NESTED_SEQUENCE_FIELD,
                    CoreOptions.NESTED_KEY_NULL_STRATEGY,
                    CoreOptions.COUNT_LIMIT);

    // Schema before the first restoration. Intermediate copies may already use historical names.
    private final TableSchema source;

    // Keys changed by this restoration, including keys removed from the scan options.
    private final Set<String> restoredKeys;

    // Both names of renamed fields, plus fields whose ordering field IDs changed.
    private final Set<String> changedFields;

    // Default aggregation function inherited by affected fields unless overridden at read time.
    @Nullable private final String historicalDefaultAggFunc;

    private HistoricalSequenceGroups(
            TableSchema source,
            TableSchema historical,
            Set<String> renamed,
            Map<String, List<String>> groups) {
        this.source = source;
        this.historicalDefaultAggFunc =
                historical.options().get(CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key());
        this.changedFields = new HashSet<>(renamed);
        this.restoredKeys = new HashSet<>(groups.keySet());

        // A sibling's rename must not change a field still bound to the same ordering IDs.
        Map<String, List<Integer>> before = orderingIdsByField(historical, groups);
        Map<String, List<Integer>> after = orderingIdsByField(source, groups);
        for (String field : Sets.union(before.keySet(), after.keySet())) {
            if (!Objects.equals(before.get(field), after.get(field))) {
                changedFields.add(field);
            }
        }

        for (String field : changedFields) {
            for (String suffix : AGGREGATION_OPTIONS) {
                restoredKeys.add(fieldOptionKey(field, suffix));
            }
        }
        for (String group : groups.keySet()) {
            if (!source.options().containsKey(group)
                    || !historical.options().containsKey(group)
                    || !Collections.disjoint(renamed, groups.get(group))) {
                restoredKeys.add(group + ".sort-order");
            }
        }
        addSequenceOptionKeys(source, renamed);
        addSequenceOptionKeys(historical, renamed);
    }

    /**
     * Updates {@code options} in place for sequence groups affected by column renames. When
     * switching snapshots, first undo the previous changes so that the target is compared with the
     * original source schema. Explicit overrides and removals take precedence throughout.
     *
     * @return the restoration state, or {@code null} if no restoration is needed
     */
    @Nullable
    static HistoricalSequenceGroups restore(
            TableSchema current,
            TableSchema historical,
            Map<String, String> options,
            Set<String> dynamicOptionKeys,
            @Nullable HistoricalSequenceGroups previous) {
        if (previous != null) {
            current = previous.source;
            previous.resetOptionsFrom(current, options, dynamicOptionKeys);
        }

        // REPLACE TABLE can reuse field IDs across merge engines. Keep the current sequence
        // groups when the snapshot was written by a different engine.
        CoreOptions historicalOptions = CoreOptions.fromMap(historical.options());
        if (historicalOptions.mergeEngine() != CoreOptions.MergeEngine.PARTIAL_UPDATE) {
            return null;
        }

        ImmutableSetMultimap<String, String> fieldsByGroup =
                indexFieldsByGroup(current, historical);
        Set<String> renamed = renamedFields(current, historical, fieldsByGroup.inverse().keySet());
        if (renamed.isEmpty()) {
            return null;
        }

        Map<String, List<String>> groups = affectedGroups(fieldsByGroup, renamed);
        HistoricalSequenceGroups result =
                new HistoricalSequenceGroups(current, historical, renamed, groups);
        Map<String, String> target = historical.options();
        // A restored sequence group cannot coexist with whole-row deletion enabled later.
        if (Sets.difference(groups.keySet(), dynamicOptionKeys).stream()
                .anyMatch(target::containsKey)) {
            result.restoredKeys.add(CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key());
        }
        // A field with a restored aggregate may have become a sequence field after the snapshot.
        String sequence = CoreOptions.SEQUENCE_FIELD.key();
        if (CoreOptions.fromMap(options).sequenceField().stream()
                .map(field -> fieldOptionKey(field, CoreOptions.AGG_FUNCTION))
                .filter(result.restoredKeys::contains)
                .filter(key -> !dynamicOptionKeys.contains(key))
                .anyMatch(target::containsKey)) {
            result.restoredKeys.add(sequence);
        }
        // Restore the row ordering with its direction. A historical sequence field cannot
        // keep an explicit aggregate added after the snapshot.
        if (result.restoredKeys.contains(sequence) && !dynamicOptionKeys.contains(sequence)) {
            result.restoredKeys.add(CoreOptions.SEQUENCE_FIELD_SORT_ORDER.key());
            for (String field : historicalOptions.sequenceField()) {
                result.restoredKeys.add(fieldOptionKey(field, CoreOptions.AGG_FUNCTION));
            }
        }
        result.restoredKeys.removeAll(dynamicOptionKeys);
        result.restoredKeys.removeIf(k -> Objects.equals(options.get(k), target.get(k)));
        result.resetOptionsFrom(historical, options, Collections.emptySet());
        return result;
    }

    /**
     * Resets tracked keys to their values in the supplied schema and removes keys absent from it.
     * Skips dynamic overrides, including explicit removals.
     */
    private void resetOptionsFrom(
            TableSchema schema, Map<String, String> options, Set<String> dynamicOptionKeys) {
        for (String key : Sets.difference(restoredKeys, dynamicOptionKeys)) {
            options.compute(key, (k, v) -> schema.options().get(k));
        }
    }

    /**
     * Maps each field in an affected group to the IDs of its ordering columns in declaration order.
     * The IDs stay stable when an ordering column is renamed.
     */
    private static Map<String, List<Integer>> orderingIdsByField(
            TableSchema schema, Map<String, List<String>> groups) {
        Map<String, Integer> ids = new HashMap<>();
        schema.fields().forEach(field -> ids.put(field.name(), field.id()));
        Map<String, List<Integer>> bindings = new HashMap<>();
        for (String key : groups.keySet()) {
            String members = schema.options().get(key);
            if (members != null) {
                List<String> ordering = groups.get(key);
                List<Integer> binding =
                        ordering.stream().map(ids::get).collect(Collectors.toList());
                ordering.forEach(name -> bindings.put(name, binding));
                sequenceGroupProtectedFields(members).forEach(name -> bindings.put(name, binding));
            }
        }
        return bindings;
    }

    private static String fieldOptionKey(String field, String suffix) {
        return CoreOptions.FIELDS_PREFIX + "." + field + "." + suffix;
    }

    private void addSequenceOptionKeys(TableSchema schema, Set<String> renamed) {
        String deleteKey = CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP.key();
        String delete = schema.options().get(deleteKey);
        if (delete != null
                && !Collections.disjoint(
                        changedFields, Arrays.asList(delete.split(CoreOptions.FIELDS_SEPARATOR)))) {
            restoredKeys.add(deleteKey);
        }
        if (!Collections.disjoint(renamed, CoreOptions.fromMap(schema.options()).sequenceField())) {
            restoredKeys.add(CoreOptions.SEQUENCE_FIELD.key());
        }
    }

    /** Maps each group option key to its ordering and protected field names across both schemas. */
    private static ImmutableSetMultimap<String, String> indexFieldsByGroup(
            TableSchema current, TableSchema historical) {
        ImmutableSetMultimap.Builder<String, String> groups = ImmutableSetMultimap.builder();
        for (TableSchema schema : Arrays.asList(current, historical)) {
            for (Map.Entry<String, String> option : schema.options().entrySet()) {
                String key = option.getKey();
                if (isSequenceGroupOption(key)) {
                    groups.putAll(key, sequenceGroupOrderingFields(key));
                    groups.putAll(key, sequenceGroupProtectedFields(option.getValue()));
                }
            }
        }
        return groups.build();
    }

    /**
     * Matches fields by ID to detect renames, including name swaps. Keeps both names if either
     * appears in a sequence group.
     */
    private static Set<String> renamedFields(
            TableSchema current, TableSchema historical, Set<String> groupFields) {
        if (groupFields.isEmpty()) {
            return Collections.emptySet();
        }
        Set<String> renamed = new HashSet<>();
        Map<Integer, DataField> oldFields = historical.idToFieldMap();
        for (DataField field : current.fields()) {
            DataField old = oldFields.get(field.id());
            if (old != null
                    && !old.name().equals(field.name())
                    && (groupFields.contains(field.name()) || groupFields.contains(old.name()))) {
                renamed.add(old.name());
                renamed.add(field.name());
            }
        }
        return renamed;
    }

    /**
     * Maps affected group keys to their ordering column names. Follows shared field names across
     * schemas so both declarations can be restored when a field moves between groups.
     */
    private static Map<String, List<String>> affectedGroups(
            ImmutableSetMultimap<String, String> groupFields, Set<String> renamed) {
        Map<String, List<String>> affected = new HashMap<>();
        ArrayDeque<String> pending = new ArrayDeque<>(renamed);
        while (!pending.isEmpty()) {
            for (String group : groupFields.inverse().get(pending.remove())) {
                if (!affected.containsKey(group)) {
                    affected.put(group, sequenceGroupOrderingFields(group));
                    pending.addAll(groupFields.get(group));
                }
            }
        }
        return affected;
    }

    /** Resolves inherited aggregation functions after copy and runtime overrides are known. */
    TableSchema applyAggregationDefaults(TableSchema schema, Set<String> dynamicOptionKeys) {
        String defaultKey = CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key();
        if (dynamicOptionKeys.contains(defaultKey)
                || Objects.equals(historicalDefaultAggFunc, schema.options().get(defaultKey))) {
            return schema;
        }

        Set<String> fields = new HashSet<>(schema.fieldNames());
        schema.primaryKeys().forEach(fields::remove);
        for (String key : schema.options().keySet()) {
            if (isSequenceGroupOption(key)) {
                sequenceGroupOrderingFields(key).forEach(fields::remove);
            }
        }

        Map<String, String> resolved = new HashMap<>(schema.options());
        // A newly added default cannot be cancelled with a field option. In that case
        // expand it only on the other value fields and leave the historical ones implicit.
        String fallback = historicalDefaultAggFunc == null ? resolved.remove(defaultKey) : null;
        for (String field : fields) {
            String key = fieldOptionKey(field, CoreOptions.AGG_FUNCTION);
            String function =
                    changedFields.contains(field) && !dynamicOptionKeys.contains(key)
                            ? historicalDefaultAggFunc
                            : fallback;
            if (function != null) {
                resolved.putIfAbsent(key, function);
            }
        }
        return schema.copy(resolved);
    }
}
