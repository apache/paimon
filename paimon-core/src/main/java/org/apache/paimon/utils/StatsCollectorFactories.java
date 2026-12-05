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

package org.apache.paimon.utils;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.statistics.NoneSimpleColStatsCollector;
import org.apache.paimon.statistics.SimpleColStatsCollector;
import org.apache.paimon.statistics.TruncateSimpleColStatsCollector;
import org.apache.paimon.table.SpecialFields;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.paimon.CoreOptions.FIELDS_PREFIX;
import static org.apache.paimon.CoreOptions.STATS_MODE_SUFFIX;
import static org.apache.paimon.options.ConfigOptions.key;

/** The stats utils to create {@link SimpleColStatsCollector.Factory}s. */
public class StatsCollectorFactories {

    private final CoreOptions options;
    private final Map<List<String>, SimpleColStatsCollector.Factory[]> cache =
            new ConcurrentHashMap<>();

    public StatsCollectorFactories(CoreOptions options) {
        this.options = options;
    }

    public SimpleColStatsCollector.Factory[] statsCollectors(List<String> fieldNames) {
        return cache.computeIfAbsent(
                fieldNames, k -> createStatsFactories(options.statsMode(), options, fieldNames));
    }

    public static SimpleColStatsCollector.Factory[] createStatsFactories(
            String statsMode, CoreOptions options, List<String> fields) {
        return createStatsFactories(statsMode, options, fields, Collections.emptyList());
    }

    public static SimpleColStatsCollector.Factory[] createStatsFactories(
            String statsMode, CoreOptions coreOptions, List<String> fields, List<String> keyNames) {
        return createStatsFactories(statsMode, coreOptions, fields, keyNames, false);
    }

    public static SimpleColStatsCollector.Factory[] createStatsFactoriesForAvro(
            String statsMode, CoreOptions options, List<String> fields, List<String> keyNames) {
        return createStatsFactories(statsMode, options, fields, keyNames, true);
    }

    private static SimpleColStatsCollector.Factory[] createStatsFactories(
            String statsMode,
            CoreOptions coreOptions,
            List<String> fields,
            List<String> keyNames,
            boolean avro) {
        Options options = coreOptions.toConfiguration();
        Set<String> statsColumns = coreOptions.statsColumns();
        String expireTimeField =
                statsColumns.isEmpty() || coreOptions.recordLevelExpireTime() == null
                        ? null
                        : coreOptions.recordLevelTimeField();
        SimpleColStatsCollector.Factory[] modes =
                new SimpleColStatsCollector.Factory[fields.size()];
        int columnCount = 0;
        int prefixColumnNum = coreOptions.statsKeepFirstNColumns();
        for (int i = 0; i < fields.size(); i++) {
            String field = fields.get(i);
            boolean internalField =
                    SpecialFields.isSystemField(field)
                            || keyNames.contains(SpecialFields.KEY_FIELD_PREFIX + field);
            boolean useExistingSelection =
                    statsColumns.isEmpty() || internalField || field.equals(expireTimeField);
            if (!useExistingSelection && !statsColumns.contains(field)) {
                modes[i] = NoneSimpleColStatsCollector::new;
                columnCount++;
                continue;
            }

            String fieldMode = fieldMode(options, field);
            if (fieldMode != null) {
                modes[i] = SimpleColStatsCollector.from(fieldMode);
            } else if (!avro && internalField) {
                modes[i] = () -> new TruncateSimpleColStatsCollector(128);
                continue;
            } else if (useExistingSelection
                    && prefixColumnNum >= 0
                    && columnCount >= prefixColumnNum) {
                modes[i] = NoneSimpleColStatsCollector::new;
            } else {
                modes[i] = SimpleColStatsCollector.from(statsMode);
            }
            columnCount++;
        }
        return modes;
    }

    private static String fieldMode(Options options, String field) {
        return options.get(
                key(String.format("%s.%s.%s", FIELDS_PREFIX, field, STATS_MODE_SUFFIX))
                        .stringType()
                        .noDefaultValue());
    }
}
