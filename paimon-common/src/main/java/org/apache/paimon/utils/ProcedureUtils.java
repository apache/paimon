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
import org.apache.paimon.options.ExpireConfig;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Utils for procedure. */
public class ProcedureUtils {

    /**
     * Parse comma-separated names; backticks preserve whitespace and doubled backticks escape it.
     */
    public static List<String> parseColumnNames(String columns) {
        checkArgument(columns != null, "Stats columns must not be null.");
        List<String> names = new ArrayList<>();
        StringBuilder name = new StringBuilder();
        boolean quoted = false;
        boolean inQuote = false;
        for (int i = 0; i < columns.length(); i++) {
            char c = columns.charAt(i);
            if (inQuote) {
                if (c == '`') {
                    if (i + 1 < columns.length() && columns.charAt(i + 1) == '`') {
                        name.append(c);
                        i++;
                    } else {
                        inQuote = false;
                    }
                } else {
                    name.append(c);
                }
            } else if (c == ',') {
                names.add(quoted ? name.toString() : name.toString().trim());
                name.setLength(0);
                quoted = false;
            } else if (c == '`') {
                checkArgument(
                        !quoted && name.toString().trim().isEmpty(), "Invalid quoted column list.");
                name.setLength(0);
                quoted = true;
                inQuote = true;
            } else if (quoted) {
                checkArgument(Character.isWhitespace(c), "Invalid quoted column list.");
            } else {
                name.append(c);
            }
        }
        checkArgument(!inQuote, "Unclosed quoted column name.");
        names.add(quoted ? name.toString() : name.toString().trim());
        return names;
    }

    public static Map<String, String> fillInPartitionOptions(
            String expireStrategy,
            String timestampFormatter,
            String timestampPattern,
            String expirationTime,
            Integer maxExpires,
            String options) {

        HashMap<String, String> dynamicOptions = new HashMap<>();
        putAllOptions(dynamicOptions, options);
        putIfNotEmpty(
                dynamicOptions, CoreOptions.PARTITION_EXPIRATION_STRATEGY.key(), expireStrategy);
        putIfNotEmpty(
                dynamicOptions,
                CoreOptions.PARTITION_TIMESTAMP_FORMATTER.key(),
                timestampFormatter);
        putIfNotEmpty(
                dynamicOptions, CoreOptions.PARTITION_TIMESTAMP_PATTERN.key(), timestampPattern);
        putIfNotEmpty(dynamicOptions, CoreOptions.PARTITION_EXPIRATION_TIME.key(), expirationTime);
        // Set check interval to 0 for dedicated partition expiration.
        putIfNotEmpty(dynamicOptions, CoreOptions.PARTITION_EXPIRATION_CHECK_INTERVAL.key(), "0");
        putIfNotEmpty(
                dynamicOptions,
                CoreOptions.PARTITION_EXPIRATION_MAX_NUM.key(),
                maxExpires == null ? null : String.valueOf(maxExpires));
        return dynamicOptions;
    }

    public static void putAllOptions(HashMap<String, String> dynamicOptions, String options) {
        if (!StringUtils.isNullOrWhitespaceOnly(options)) {
            dynamicOptions.putAll(ParameterUtils.parseCommaSeparatedKeyValues(options));
        }
    }

    public static void putIfNotEmpty(
            HashMap<String, String> dynamicOptions, String key, String value) {
        if (!StringUtils.isNullOrWhitespaceOnly(value)) {
            dynamicOptions.put(key, value);
        }
    }

    public static ExpireConfig.Builder fillInSnapshotOptions(
            CoreOptions tableOptions,
            Integer retainMax,
            Integer retainMin,
            String olderThanStr,
            Integer maxDeletes) {

        ExpireConfig.Builder builder = ExpireConfig.builder();
        builder.snapshotRetainMax(
                        Optional.ofNullable(retainMax).orElse(tableOptions.snapshotNumRetainMax()))
                .snapshotRetainMin(
                        Optional.ofNullable(retainMin).orElse(tableOptions.snapshotNumRetainMin()))
                .snapshotMaxDeletes(
                        Optional.ofNullable(maxDeletes).orElse(tableOptions.snapshotExpireLimit()))
                .snapshotTimeRetain(tableOptions.snapshotTimeRetain());
        // Unset changelog options must follow the effective snapshot options, including overrides.
        builder.changelogRetainMin(
                        tableOptions
                                .toConfiguration()
                                .getOptional(CoreOptions.CHANGELOG_NUM_RETAINED_MIN)
                                .orElse(null))
                .changelogRetainMax(
                        tableOptions
                                .toConfiguration()
                                .getOptional(CoreOptions.CHANGELOG_NUM_RETAINED_MAX)
                                .orElse(null))
                .changelogTimeRetain(
                        tableOptions
                                .toConfiguration()
                                .getOptional(CoreOptions.CHANGELOG_TIME_RETAINED)
                                .orElse(null));
        if (!StringUtils.isNullOrWhitespaceOnly(olderThanStr)) {
            long olderThanMills =
                    DateTimeUtils.parseTimestampData(olderThanStr, 3, TimeZone.getDefault())
                            .getMillisecond();
            builder.snapshotTimeRetain(
                    Duration.ofMillis(System.currentTimeMillis() - olderThanMills));
        }
        return builder;
    }

    public static ExpireConfig.Builder fillInChangelogOptions(
            CoreOptions tableOptions,
            Integer retainMax,
            Integer retainMin,
            String olderThanStr,
            Integer maxDeletes) {

        ExpireConfig.Builder builder = ExpireConfig.builder();
        builder.snapshotRetainMax(tableOptions.snapshotNumRetainMax())
                .snapshotRetainMin(tableOptions.snapshotNumRetainMin())
                .snapshotTimeRetain(tableOptions.snapshotTimeRetain())
                .snapshotMaxDeletes(tableOptions.snapshotExpireLimit())
                .changelogRetainMax(
                        Optional.ofNullable(retainMax).orElse(tableOptions.changelogNumRetainMax()))
                .changelogRetainMin(
                        Optional.ofNullable(retainMin).orElse(tableOptions.changelogNumRetainMin()))
                .changelogMaxDeletes(
                        Optional.ofNullable(maxDeletes).orElse(tableOptions.snapshotExpireLimit()))
                .changelogTimeRetain(tableOptions.changelogTimeRetain());
        if (!StringUtils.isNullOrWhitespaceOnly(olderThanStr)) {
            long olderThanMills =
                    DateTimeUtils.parseTimestampData(olderThanStr, 3, TimeZone.getDefault())
                            .getMillisecond();
            builder.changelogTimeRetain(
                    Duration.ofMillis(System.currentTimeMillis() - olderThanMills));
        }
        return builder;
    }
}
