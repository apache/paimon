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
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link StatisticsSchemaCompatibility}. */
public class StatisticsSchemaCompatibilityTest {

    @Test
    public void testCompatibleMetadataOnlyChanges() {
        Map<String, String> oldOptions = new HashMap<>();
        oldOptions.put(CoreOptions.BUCKET.key(), "4");
        oldOptions.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key(), "10");

        Map<String, String> newOptions = new HashMap<>(oldOptions);
        newOptions.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key(), "20");
        newOptions.put(CoreOptions.CHANGELOG_NUM_RETAINED_MIN.key(), "5");
        newOptions.put(CoreOptions.TAG_NUM_RETAINED_MAX.key(), "30");
        newOptions.put(CoreOptions.CONSUMER_EXPIRATION_TIME.key(), "1 d");
        newOptions.put(CoreOptions.PARTITION_MARK_DONE_ACTION.key(), "done-partition");
        newOptions.put(CoreOptions.PARTITION_MARK_DONE_ACTION_URL.key(), "http://example.com");
        newOptions.put(Catalog.OWNER_PROP, "alice");

        TableSchema oldSchema =
                new TableSchema(
                        TableSchema.PAIMON_08_VERSION,
                        0L,
                        baseFields(),
                        2,
                        Collections.singletonList("pt"),
                        Arrays.asList("pt", "id"),
                        oldOptions,
                        "old comment",
                        1000L);
        TableSchema newSchema = schemaWith(1L, baseFields(), newOptions, "new comment");
        TableSchema resetSchema =
                baseSchema(2L, Collections.singletonMap(CoreOptions.BUCKET.key(), "4"));

        assertThat(StatisticsSchemaCompatibility.isCompatible(oldSchema, oldSchema)).isTrue();
        assertThat(StatisticsSchemaCompatibility.isCompatible(oldSchema, newSchema)).isTrue();
        assertThat(StatisticsSchemaCompatibility.isCompatible(newSchema, resetSchema)).isTrue();
        assertThat(
                        StatisticsSchemaCompatibility.isCompatible(
                                oldSchema, oldSchema.copy(newOptions)))
                .isTrue();

        // Retention and tag options remain compatible on standard full scans (including legacy
        // log.scan=latest-full).
        assertThat(
                        StatisticsSchemaCompatibility.isCompatible(
                                baseSchema(
                                        0L,
                                        Collections.singletonMap(
                                                CoreOptions.TAG_CREATION_PERIOD.key(), "hourly")),
                                baseSchema(
                                        1L,
                                        Collections.singletonMap(
                                                CoreOptions.TAG_CREATION_PERIOD.key(), "daily"))))
                .isTrue();
        Map<String, String> legacyFull = Collections.singletonMap("log.scan", "latest-full");
        Map<String, String> legacyFullUpdated = new HashMap<>(legacyFull);
        legacyFullUpdated.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX.key(), "5");
        assertThat(
                        StatisticsSchemaCompatibility.isCompatible(
                                baseSchema(0L, legacyFull), baseSchema(1L, legacyFullUpdated)))
                .isTrue();

        // SET and RESET through both the current and the legacy (fallback) key
        for (String key :
                Arrays.asList(
                        CoreOptions.SNAPSHOT_CLEAN_EMPTY_DIRECTORIES.key(),
                        "snapshot.expire.clean-empty-directories")) {
            TableSchema set = baseSchema(1L, Collections.singletonMap(key, "true"));
            assertThat(
                            StatisticsSchemaCompatibility.isCompatible(
                                    baseSchema(0L, Collections.emptyMap()), set))
                    .isTrue();
            assertThat(
                            StatisticsSchemaCompatibility.isCompatible(
                                    set, baseSchema(2L, Collections.emptyMap())))
                    .isTrue();
        }
    }

    @Test
    public void testIncompatibleOptionsAndNonFullScanModes() {
        TableSchema base = baseSchema(0L, Collections.emptyMap());
        List<String> incompatibleKeys =
                Arrays.asList(
                        CoreOptions.RECORD_LEVEL_EXPIRE_TIME.key(),
                        CoreOptions.SEQUENCE_FIELD.key(),
                        "fields.v.aggregate-function",
                        CoreOptions.BUCKET.key(),
                        CoreOptions.DELETION_VECTORS_ENABLED.key(),
                        CoreOptions.SCAN_FALLBACK_BRANCH.key(),
                        CoreOptions.PARTITION_DEFAULT_NAME.key(),
                        CoreOptions.PARTITION_EXPIRATION_TIME.key(),
                        CoreOptions.END_INPUT_CHECK_PARTITION_EXPIRE.key(),
                        CoreOptions.PARTITION_TIMESTAMP_PATTERN.key(),
                        CoreOptions.PARTITION_SINK_STRATEGY.key(),
                        CoreOptions.MATERIALIZED_TABLE_DEFINITION_QUERY.key(),
                        "partition.mark-done-action-custom",
                        CoreOptions.IGNORE_DELETE.key(),
                        CoreOptions.COMMIT_FORCE_COMPACT.key(),
                        CoreOptions.SNAPSHOT_IGNORE_EMPTY_COMMIT.key(),
                        CoreOptions.MANIFEST_TARGET_FILE_SIZE.key(),
                        CoreOptions.SCAN_BUCKET.key(),
                        "unknown.custom.option");

        for (String key : incompatibleKeys) {
            TableSchema changed = baseSchema(1L, Collections.singletonMap(key, "1"));
            assertThat(StatisticsSchemaCompatibility.isCompatible(base, changed)).isFalse();
            assertThat(StatisticsSchemaCompatibility.isCompatible(changed, base)).isFalse();
        }

        // Same-ID copy with non-metadata option and mixed metadata + non-metadata option
        assertThat(
                        StatisticsSchemaCompatibility.isCompatible(
                                base,
                                base.copy(
                                        Collections.singletonMap(
                                                CoreOptions.IGNORE_DELETE.key(), "true"))))
                .isFalse();
        Map<String, String> mixed = new HashMap<>();
        mixed.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key(), "20");
        mixed.put(CoreOptions.RECORD_LEVEL_EXPIRE_TIME.key(), "1 h");
        assertThat(StatisticsSchemaCompatibility.isCompatible(base, baseSchema(1L, mixed)))
                .isFalse();

        // Persisted non-full / history-dependent scan modes (including legacy aliases) reject
        // comment and retention/tag/changelog changes.
        List<Map<String, String>> nonFullScanBases =
                Arrays.asList(
                        Collections.singletonMap(
                                CoreOptions.INCREMENTAL_TO_AUTO_TAG.key(), "2024-01-01 01"),
                        Collections.singletonMap(
                                CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP.key(), "1000,2000"),
                        Collections.singletonMap(CoreOptions.INCREMENTAL_BETWEEN.key(), "1,5"),
                        Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "tag1"),
                        Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"),
                        Collections.singletonMap(CoreOptions.SCAN_MODE.key(), "compacted-full"),
                        Collections.singletonMap(CoreOptions.SCAN_MODE.key(), "latest-delta"),
                        Collections.singletonMap("log.scan", "compacted-full"),
                        Collections.singletonMap("log.scan.timestamp-millis", "1000"),
                        Collections.singletonMap(CoreOptions.BATCH_SCAN_MODE.key(), "compact"),
                        Collections.singletonMap(CoreOptions.SCAN_BUCKET.key(), "0"));
        List<String> historySensitiveKeys =
                Arrays.asList(
                        CoreOptions.SNAPSHOT_NUM_RETAINED_MAX.key(),
                        CoreOptions.TAG_CREATION_PERIOD.key(),
                        CoreOptions.TAG_TIME_EXPIRE_ENABLED.key(),
                        CoreOptions.CHANGELOG_TIME_RETAINED.key());
        for (Map<String, String> scanBase : nonFullScanBases) {
            assertThat(
                            StatisticsSchemaCompatibility.isCompatible(
                                    baseSchema(0L, scanBase),
                                    schemaWith(1L, baseFields(), scanBase, "updated comment")))
                    .isFalse();
            for (String key : historySensitiveKeys) {
                Map<String, String> updated = new HashMap<>(scanBase);
                updated.put(key, "changed");
                assertThat(
                                StatisticsSchemaCompatibility.isCompatible(
                                        baseSchema(0L, scanBase), baseSchema(1L, updated)))
                        .isFalse();
            }
        }
    }

    @Test
    public void testIncompatibleDataSchema() {
        TableSchema base = baseSchema(0L, Collections.emptyMap());
        DataField pt = new DataField(0, "pt", DataTypes.INT().notNull());
        DataField id = new DataField(1, "id", DataTypes.INT().notNull());

        List<List<DataField>> incompatibleFields =
                Arrays.asList(
                        Arrays.asList(
                                pt,
                                id,
                                new DataField(2, "v", DataTypes.INT()),
                                new DataField(3, "extra", DataTypes.STRING())),
                        Arrays.asList(pt, id, new DataField(2, "v_renamed", DataTypes.INT())),
                        Arrays.asList(pt, id, new DataField(3, "v", DataTypes.INT())),
                        Arrays.asList(pt, id, new DataField(2, "v", DataTypes.BIGINT())));
        for (List<DataField> fields : incompatibleFields) {
            assertThat(
                            StatisticsSchemaCompatibility.isCompatible(
                                    base, schemaWith(1L, fields, Collections.emptyMap(), null)))
                    .isFalse();
        }

        // Same fields but an allocated field ID (e.g. a column added and dropped in one ALTER)
        assertThat(
                        StatisticsSchemaCompatibility.isCompatible(
                                base,
                                new TableSchema(
                                        1L,
                                        baseFields(),
                                        3,
                                        base.partitionKeys(),
                                        base.primaryKeys(),
                                        Collections.emptyMap(),
                                        null)))
                .isFalse();

        assertThat(
                        StatisticsSchemaCompatibility.isCompatible(
                                base,
                                new TableSchema(
                                        1L,
                                        baseFields(),
                                        2,
                                        base.partitionKeys(),
                                        Collections.emptyList(),
                                        Collections.emptyMap(),
                                        null)))
                .isFalse();
        assertThat(
                        StatisticsSchemaCompatibility.isCompatible(
                                base,
                                new TableSchema(
                                        1L,
                                        baseFields(),
                                        2,
                                        Collections.emptyList(),
                                        base.primaryKeys(),
                                        Collections.emptyMap(),
                                        null)))
                .isFalse();
    }

    private static List<DataField> baseFields() {
        return Arrays.asList(
                new DataField(0, "pt", DataTypes.INT().notNull()),
                new DataField(1, "id", DataTypes.INT().notNull()),
                new DataField(2, "v", DataTypes.INT()));
    }

    private static TableSchema baseSchema(long id, Map<String, String> options) {
        return schemaWith(id, baseFields(), options, null);
    }

    private static TableSchema schemaWith(
            long id, List<DataField> fields, Map<String, String> options, String comment) {
        return new TableSchema(
                id,
                fields,
                fields.stream().mapToInt(DataField::id).max().orElse(0),
                Collections.singletonList("pt"),
                Arrays.asList("pt", "id"),
                options,
                comment);
    }
}
