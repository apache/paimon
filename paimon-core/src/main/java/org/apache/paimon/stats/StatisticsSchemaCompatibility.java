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

package org.apache.paimon.stats;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.FallbackKey;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.TableSchema;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Compatibility checks for inheriting {@link Statistics} across {@link TableSchema} versions.
 *
 * <p>Statistics remain valid when the underlying data schema (fields, primary keys, and partition
 * keys) is unchanged and only metadata-only table options or the table comment were modified.
 */
public final class StatisticsSchemaCompatibility {

    /**
     * Table options that only control snapshot/changelog/tag retention, tag creation, consumers,
     * partition mark-done, or ownership. They do not change the data visible to a full scan.
     */
    private static final Set<String> METADATA_ONLY_OPTIONS =
            keysOf(
                    CoreOptions.SNAPSHOT_NUM_RETAINED_MIN,
                    CoreOptions.SNAPSHOT_NUM_RETAINED_MAX,
                    CoreOptions.SNAPSHOT_TIME_RETAINED,
                    CoreOptions.SNAPSHOT_EXPIRE_EXECUTION_MODE,
                    CoreOptions.SNAPSHOT_EXPIRE_LIMIT,
                    CoreOptions.SNAPSHOT_CLEAN_EMPTY_DIRECTORIES,
                    CoreOptions.CHANGELOG_NUM_RETAINED_MIN,
                    CoreOptions.CHANGELOG_NUM_RETAINED_MAX,
                    CoreOptions.CHANGELOG_TIME_RETAINED,
                    CoreOptions.TAG_AUTOMATIC_CREATION,
                    CoreOptions.TAG_CREATION_PERIOD,
                    CoreOptions.TAG_CREATION_DELAY,
                    CoreOptions.TAG_PERIOD_FORMATTER,
                    CoreOptions.TAG_PERIOD_DURATION,
                    CoreOptions.TAG_NUM_RETAINED_MAX,
                    CoreOptions.TAG_DEFAULT_TIME_RETAINED,
                    CoreOptions.TAG_TIME_EXPIRE_ENABLED,
                    CoreOptions.TAG_AUTOMATIC_COMPLETION,
                    CoreOptions.TAG_BATCH_CUSTOMIZED_NAME,
                    CoreOptions.TAG_CREATE_SUCCESS_FILE,
                    CoreOptions.TAG_CALLBACKS,
                    CoreOptions.CONSUMER_EXPIRATION_TIME,
                    CoreOptions.CONSUMER_CHANGELOG_ONLY,
                    CoreOptions.PARTITION_MARK_DONE_ACTION,
                    CoreOptions.PARTITION_MARK_DONE_WHEN_END_INPUT,
                    CoreOptions.PARTITION_MARK_DONE_CUSTOM_CLASS,
                    CoreOptions.PARTITION_MARK_DONE_ACTION_URL,
                    CoreOptions.PARTITION_MARK_DONE_ACTION_PARAMS,
                    CoreOptions.PARTITION_IDLE_TIME_TO_REPORT_STATISTIC);

    /**
     * Persisted scan options that read a subset of the latest full snapshot but are not reflected
     * in {@link CoreOptions#startupMode()}.
     */
    private static final List<ConfigOption<?>> NON_FULL_SCAN_OPTIONS =
            Collections.unmodifiableList(
                    Arrays.asList(CoreOptions.SCAN_BUCKET, CoreOptions.INCREMENTAL_TO_AUTO_TAG));

    /** Collects the keys of the options, including their fallback (legacy) keys. */
    private static Set<String> keysOf(ConfigOption<?>... options) {
        Set<String> keys = new HashSet<>(Arrays.asList(Catalog.OWNER_PROP, Catalog.COMMENT_PROP));
        for (ConfigOption<?> option : options) {
            keys.add(option.key());
            for (FallbackKey fallbackKey : option.fallbackKeys()) {
                keys.add(fallbackKey.getKey());
            }
        }
        return Collections.unmodifiableSet(keys);
    }

    private StatisticsSchemaCompatibility() {}

    /**
     * Returns whether statistics that are valid under {@code oldSchema} remain valid after an
     * {@code ALTER TABLE} changes it to {@code newSchema}.
     */
    public static boolean isCompatible(TableSchema oldSchema, TableSchema newSchema) {
        if (!Objects.equals(oldSchema.partitionKeys(), newSchema.partitionKeys())
                || !Objects.equals(oldSchema.primaryKeys(), newSchema.primaryKeys())
                || !Objects.equals(oldSchema.fields(), newSchema.fields())
                || oldSchema.highestFieldId() != newSchema.highestFieldId()) {
            return false;
        }
        Map<String, String> oldMap = oldSchema.options();
        Map<String, String> newMap = newSchema.options();
        if (!hasStandardFullScanMode(oldMap) || !hasStandardFullScanMode(newMap)) {
            return false;
        }
        return oldMap.equals(newMap) || areOptionsMetadataOnlyChanged(oldMap, newMap);
    }

    private static boolean isMetadataOnlyOption(String key) {
        return METADATA_ONLY_OPTIONS.contains(key);
    }

    private static boolean areOptionsMetadataOnlyChanged(
            Map<String, String> oldMap, Map<String, String> newMap) {
        for (Map.Entry<String, String> entry : oldMap.entrySet()) {
            String key = entry.getKey();
            if (!Objects.equals(entry.getValue(), newMap.get(key)) && !isMetadataOnlyOption(key)) {
                return false;
            }
        }
        for (Map.Entry<String, String> entry : newMap.entrySet()) {
            if (!oldMap.containsKey(entry.getKey()) && !isMetadataOnlyOption(entry.getKey())) {
                return false;
            }
        }
        return true;
    }

    private static boolean hasStandardFullScanMode(Map<String, String> options) {
        Options conf = Options.fromMap(options);
        for (ConfigOption<?> option : NON_FULL_SCAN_OPTIONS) {
            if (conf.contains(option)) {
                return false;
            }
        }
        try {
            CoreOptions coreOptions = new CoreOptions(conf);
            CoreOptions.StartupMode startupMode = coreOptions.startupMode();
            if (startupMode != CoreOptions.StartupMode.LATEST_FULL
                    && startupMode != CoreOptions.StartupMode.LATEST) {
                return false;
            }
            return conf.get(CoreOptions.BATCH_SCAN_MODE) == CoreOptions.BatchScanMode.NONE;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
}
