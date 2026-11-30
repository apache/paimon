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

package org.apache.paimon;

import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.tag.Tag;
import org.apache.paimon.utils.ChangelogManager;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.SnapshotManager;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for snapshots. */
public class SnapshotTest {

    @Test
    public void testSnapshotUuid() {
        Snapshot snapshot =
                org.apache.paimon.utils.SnapshotManagerTest.createSnapshotWithMillis(1L, 1000L);

        assertThat(snapshot.uuid()).isNotNull();
        assertThat(UUID.fromString(snapshot.uuid()).toString()).isEqualTo(snapshot.uuid());
        assertThat(Snapshot.fromJson(snapshot.toJson()).uuid()).isEqualTo(snapshot.uuid());
        assertThat(
                        org.apache.paimon.utils.SnapshotManagerTest.createSnapshotWithMillis(
                                        2L, 2000L)
                                .uuid())
                .isNotEqualTo(snapshot.uuid());
    }

    @Test
    public void testJsonIgnoreProperties() {
        Snapshot snapshot =
                Snapshot.fromJson(
                        "{\n"
                                + "  \"version\" : 3,\n"
                                + "  \"id\" : 5,\n"
                                + "  \"schemaId\" : 0,\n"
                                + "  \"baseManifestList\" : null,\n"
                                + "  \"deltaManifestList\" : null,\n"
                                + "  \"changelogManifestList\" : null,\n"
                                + "  \"commitUser\" : null,\n"
                                + "  \"commitIdentifier\" : 0,\n"
                                + "  \"commitKind\" : \"APPEND\",\n"
                                + "  \"timeMillis\" : 1234,\n"
                                + "  \"totalRecordCount\" : null,\n"
                                + "  \"deltaRecordCount\" : null,\n"
                                + "  \"unknownKey\" : 22222\n"
                                + "}");
        assertThat(snapshot.uuid()).isNull();
        assertThat(snapshot.writerVersion()).isNull();
        assertThat(snapshot.refreshState()).isNull();
        assertThat(snapshot.toJson()).doesNotContain("\"refreshState\"");
    }

    @Test
    public void testRefreshStateRoundTrip() {
        Map<String, Long> sources = new LinkedHashMap<>();
        sources.put("events@main", 7L);
        sources.put("annotations@main", 3_000_000_000L);
        Snapshot snapshot =
                snapshotWithRefreshState(
                        new RefreshState(
                                sources,
                                Collections.singletonMap("events@main", "snapshot-uuid"),
                                Collections.singletonMap("events@main", "12:schema-fingerprint")));
        sources.put("events@main", 8L);

        assertThat(snapshot.refreshState().sourceSnapshots())
                .hasSize(2)
                .containsEntry("events@main", 7L)
                .containsEntry("annotations@main", 3_000_000_000L);
        String json = snapshot.toJson();
        assertThat(json).contains("\"refreshState\"", "\"sourceSnapshots\"");
        Snapshot restored = Snapshot.fromJson(json);
        assertThat(restored).isEqualTo(snapshot).hasSameHashCodeAs(snapshot);
        assertThat(restored.refreshState().sourceSnapshotUuids())
                .containsEntry("events@main", "snapshot-uuid");
        assertThat(restored.refreshState().sourceSchemaVersions())
                .containsEntry("events@main", "12:schema-fingerprint");

        ObjectNode legacyJson = JsonSerdeUtil.fromJson(json, ObjectNode.class);
        ObjectNode legacyState = (ObjectNode) legacyJson.get("refreshState");
        legacyState.remove("sourceSnapshotUuids");
        legacyState.remove("sourceSchemaVersions");
        Snapshot idOnly = Snapshot.fromJson(legacyJson.toString());
        assertThat(idOnly.refreshState().sourceSnapshots())
                .isEqualTo(snapshot.refreshState().sourceSnapshots());
        assertThat(idOnly.refreshState().sourceSnapshotUuids()).isEmpty();
        assertThat(idOnly.refreshState().sourceSchemaVersions()).isEmpty();
        legacyJson.remove("refreshState");
        Snapshot legacy = Snapshot.fromJson(legacyJson.toString());
        assertThat(legacy.refreshState()).isNull();
        assertThat(legacy).isNotEqualTo(snapshot);

        String extendedJson =
                json.replace("\"sourceSnapshots\"", "\"futureField\":true,\"sourceSnapshots\"");
        assertThat(Snapshot.fromJson(extendedJson)).isEqualTo(snapshot);
    }

    @Test
    public void testRefreshStateInTagAndChangelog() {
        Snapshot snapshot =
                snapshotWithRefreshState(
                        new RefreshState(Collections.singletonMap("events@main", 7L)));

        Changelog changelog = new Changelog(snapshot);
        assertThat(Changelog.fromJson(changelog.toJson()).refreshState())
                .isEqualTo(snapshot.refreshState());

        Tag tag =
                Tag.fromSnapshotAndTagTtl(
                        snapshot, Duration.ofHours(1), LocalDateTime.of(2025, 1, 1, 0, 0));
        assertThat(Tag.fromJson(tag.toJson()).trimToSnapshot()).isEqualTo(snapshot);
    }

    private static Snapshot snapshotWithRefreshState(RefreshState refreshState) {
        return new Snapshot(
                1L,
                0L,
                "m-0",
                null,
                "m-1",
                null,
                null,
                null,
                null,
                "user",
                null,
                0L,
                Snapshot.CommitKind.APPEND,
                1000L,
                10L,
                10L,
                null,
                null,
                null,
                null,
                null,
                null,
                refreshState);
    }

    @Test
    public void testSnapshotWriterVersion() {
        String json =
                "{\n"
                        + "  \"version\" : 3,\n"
                        + "  \"id\" : 1,\n"
                        + "  \"schemaId\" : 0,\n"
                        + "  \"baseManifestList\" : \"m-0\",\n"
                        + "  \"deltaManifestList\" : \"m-1\",\n"
                        + "  \"commitUser\" : \"user\",\n"
                        + "  \"writerVersion\" : \"java-2.1-SNAPSHOT-0123456789012345678901234567890123456789\",\n"
                        + "  \"commitIdentifier\" : 0,\n"
                        + "  \"commitKind\" : \"APPEND\",\n"
                        + "  \"timeMillis\" : 1000,\n"
                        + "  \"totalRecordCount\" : 10,\n"
                        + "  \"deltaRecordCount\" : 5\n"
                        + "}";
        Snapshot snapshot = Snapshot.fromJson(json);
        assertThat(snapshot.writerVersion())
                .isEqualTo("java-2.1-SNAPSHOT-0123456789012345678901234567890123456789");
        assertThat(Snapshot.fromJson(snapshot.toJson())).isEqualTo(snapshot);
        Changelog changelog = new Changelog(snapshot);
        assertThat(changelog.writerVersion()).isEqualTo(snapshot.writerVersion());
        assertThat(Changelog.fromJson(changelog.toJson())).isEqualTo(changelog);
    }

    @Test
    public void testSnapshotWithSizes() {
        String json =
                "{\n"
                        + "  \"version\" : 3,\n"
                        + "  \"id\" : 5,\n"
                        + "  \"schemaId\" : 0,\n"
                        + "  \"baseManifestList\" : null,\n"
                        + "  \"baseManifestListSize\" : 6,\n"
                        + "  \"deltaManifestList\" : null,\n"
                        + "  \"deltaManifestListSize\" : 8,\n"
                        + "  \"changelogManifestListSize\" : 10,\n"
                        + "  \"commitUser\" : null,\n"
                        + "  \"commitIdentifier\" : 0,\n"
                        + "  \"commitKind\" : \"APPEND\",\n"
                        + "  \"timeMillis\" : 1234,\n"
                        + "  \"totalRecordCount\" : null,\n"
                        + "  \"deltaRecordCount\" : null,\n"
                        + "  \"unknownKey\" : 22222\n"
                        + "}";
        Snapshot snapshot = Snapshot.fromJson(json);
        assertThat(snapshot.baseManifestListSize).isEqualTo(6);
        assertThat(snapshot.deltaManifestListSize).isEqualTo(8);
        assertThat(snapshot.changelogManifestListSize).isEqualTo(10);
        assertThat(Snapshot.fromJson(snapshot.toJson())).isEqualTo(snapshot);
    }

    @Test
    public void testSnapshotWithOperation() {
        // Old snapshot without operation field: operation should be null
        String oldJson =
                "{\n"
                        + "  \"version\" : 3,\n"
                        + "  \"id\" : 1,\n"
                        + "  \"schemaId\" : 0,\n"
                        + "  \"baseManifestList\" : \"m-0\",\n"
                        + "  \"deltaManifestList\" : \"m-1\",\n"
                        + "  \"commitUser\" : \"user\",\n"
                        + "  \"commitIdentifier\" : 0,\n"
                        + "  \"commitKind\" : \"APPEND\",\n"
                        + "  \"timeMillis\" : 1000,\n"
                        + "  \"totalRecordCount\" : 10,\n"
                        + "  \"deltaRecordCount\" : 5\n"
                        + "}";
        Snapshot old = Snapshot.fromJson(oldJson);
        assertThat(old.operation()).isNull();

        // New snapshot with operation field
        String newJson =
                "{\n"
                        + "  \"version\" : 3,\n"
                        + "  \"id\" : 2,\n"
                        + "  \"schemaId\" : 0,\n"
                        + "  \"baseManifestList\" : \"m-0\",\n"
                        + "  \"deltaManifestList\" : \"m-1\",\n"
                        + "  \"commitUser\" : \"user\",\n"
                        + "  \"commitIdentifier\" : 1,\n"
                        + "  \"commitKind\" : \"APPEND\",\n"
                        + "  \"timeMillis\" : 2000,\n"
                        + "  \"totalRecordCount\" : 20,\n"
                        + "  \"deltaRecordCount\" : 10,\n"
                        + "  \"operation\" : \"MERGE\"\n"
                        + "}";
        Snapshot withOp = Snapshot.fromJson(newJson);
        assertThat(withOp.operation()).isEqualTo(Snapshot.Operation.MERGE);

        // Round-trip: toJson -> fromJson preserves operation
        assertThat(Snapshot.fromJson(withOp.toJson())).isEqualTo(withOp);

        // Null operation is omitted in JSON
        assertThat(old.toJson()).doesNotContain("operation");
    }

    public static SnapshotManager newSnapshotManager(FileIO fileIO, Path tablePath) {
        return newSnapshotManager(fileIO, tablePath, DEFAULT_MAIN_BRANCH);
    }

    public static ChangelogManager newChangelogManager(FileIO fileIO, Path tablePath) {
        return new ChangelogManager(fileIO, tablePath, DEFAULT_MAIN_BRANCH);
    }

    public static SnapshotManager newSnapshotManager(FileIO fileIO, Path tablePath, String branch) {
        return new SnapshotManager(fileIO, tablePath, branch, null, null);
    }
}
