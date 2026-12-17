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

package org.apache.paimon.flink.action.cdc.mongodb.strategy;

import org.apache.paimon.flink.action.cdc.ComputedColumn;
import org.apache.paimon.flink.sink.cdc.CdcRecord;
import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecord;
import org.apache.paimon.flink.sink.cdc.RichCdcRecord;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import com.jayway.jsonpath.Option;
import com.jayway.jsonpath.spi.json.JsonProvider;
import com.jayway.jsonpath.spi.mapper.MappingProvider;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.paimon.flink.action.cdc.ComputedColumnUtils.buildComputedColumns;
import static org.apache.paimon.flink.action.cdc.mongodb.MongoDBActionUtils.FIELD_NAME;
import static org.apache.paimon.flink.action.cdc.mongodb.MongoDBActionUtils.PARSER_PATH;
import static org.apache.paimon.flink.action.cdc.mongodb.MongoDBActionUtils.START_MODE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

/** Test for {@link Mongo4VersionStrategy}. */
class Mongo4VersionStrategyTest {

    private static final String ID = "{\"_id\": {\"$oid\": \"507f1f77bcf86cd799439011\"}}";
    private static final String DOCUMENT =
            "{\"_id\": {\"$oid\": \"507f1f77bcf86cd799439011\"}, \"name\": \"scooter\"}";
    private static final String FULL_DOCUMENT =
            "{\"_id\": {\"$oid\": \"507f1f77bcf86cd799439011\"}, \"name\": \"scooter\","
                    + " \"tags\": [\"a\"], \"n\": 3}";

    @Test
    void testSpecifiedModeDelete() throws Exception {
        List<CdcRecord> records = extract(changeEvent("delete", null, ID));

        assertThat(records).hasSize(1);
        assertThat(records.get(0).kind()).isEqualTo(RowKind.DELETE);
        assertThat(records.get(0).data())
                .containsEntry("_id", "507f1f77bcf86cd799439011")
                .containsEntry("name", null);
    }

    @Test
    void testSpecifiedModeUpdate() throws Exception {
        List<CdcRecord> records = extract(changeEvent("update", DOCUMENT, ID));

        assertThat(records)
                .extracting(CdcRecord::kind)
                .containsExactly(RowKind.DELETE, RowKind.INSERT);
        assertThat(records.get(1).data())
                .containsEntry("_id", "507f1f77bcf86cd799439011")
                .containsEntry("name", "scooter");
    }

    @ParameterizedTest
    @ValueSource(strings = {"update", "replace"})
    void testSpecifiedModeRejectsRetractionWithoutPostImage(String operation) {
        ObjectNode event = changeEvent(operation, null, ID);
        assertThatIllegalArgumentException()
                .isThrownBy(() -> extract(event))
                .withMessageContaining("MongoDB " + operation + " event of db.coll")
                .withMessageContaining("changeStreamPreAndPostImages")
                .withMessageContaining("'scan.full-changelog' = 'true'");

        event.putNull("fullDocument");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> extract(event))
                .withMessageContaining("MongoDB " + operation + " event of db.coll")
                .withMessageContaining("has no fullDocument");
    }

    @ParameterizedTest
    @ValueSource(strings = {"dynamic", "specified"})
    void testFullChangelogRejectsMissingPostImage(String mode) {
        // With pre and post images, a missing fullDocument means the image was not recorded, not
        // that the document was deleted, so neither mode may drop the row.
        Configuration config = new Configuration();
        config.set(START_MODE, mode);
        config.set(FIELD_NAME, "_id,name");
        config.set(PARSER_PATH, "$._id,$.name");
        config.setString("scan.full-changelog", "true");
        for (String operation : Arrays.asList("insert", "update", "replace")) {
            ObjectNode event = changeEvent(operation, null, ID);
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> extract(event, config, Collections.emptyList()))
                    .withMessageContaining("MongoDB " + operation + " event of db.coll")
                    .withMessageContaining("post-image is not available")
                    .withMessageContaining("into empty tables, every table it writes");
        }
    }

    @Test
    void testFullChangelogKeepsDeleteAndPostImage() throws Exception {
        Configuration config = new Configuration();
        config.setString("scan.full-changelog", "true");
        assertThat(extract(changeEvent("delete", null, ID), config, Collections.emptyList()))
                .extracting(CdcRecord::kind)
                .containsExactly(RowKind.DELETE);
        assertThat(extract(changeEvent("update", DOCUMENT, ID), config, Collections.emptyList()))
                .extracting(CdcRecord::kind)
                .containsExactly(RowKind.DELETE, RowKind.INSERT);
    }

    @Test
    void testDynamicModeUpdateWithoutPostImage() throws Exception {
        ObjectNode event = changeEvent("update", null, ID);
        event.putNull("fullDocument");

        assertThat(extract(event, new Configuration(), Collections.emptyList()))
                .extracting(CdcRecord::kind)
                .containsExactly(RowKind.DELETE);
    }

    @Test
    void testSpecifiedModeInsertWithoutConfiguredField() throws Exception {
        List<CdcRecord> records = extract(changeEvent("insert", ID, ID));

        assertThat(records).hasSize(1);
        assertThat(records.get(0).data()).containsEntry("name", null);
        assertThat(records.get(0).knownFields()).isNull();
    }

    @Test
    void testSpecifiedModeRetractionKnowsOnlyDocumentKeyFields() throws Exception {
        List<CdcRecord> records =
                extract(
                        changeEvent("update", FULL_DOCUMENT, ID),
                        "_id,name,tags,size,total",
                        "$._id,$.name,$..tags,$.length(),$..n.sum()",
                        "id_prefix=substring(_id,0,3)",
                        "name_prefix=substring(name,0,3)",
                        "constant=cast(1)",
                        "now=now()");

        assertThat(records)
                .extracting(CdcRecord::kind)
                .containsExactly(RowKind.DELETE, RowKind.INSERT);
        // On the document key, a path that is not a chain of properties reads NULL instead of a
        // value of the key: [] for $..tags, 1 for $.length(), and an exception for $..n.sum().
        assertThat(records.get(0).data())
                .containsEntry("_id", "507f1f77bcf86cd799439011")
                .containsEntry("tags", null)
                .containsEntry("size", null)
                .containsEntry("total", null);
        assertThat(records.get(0).knownFields())
                .containsExactlyInAnyOrder("_id", "id_prefix", "constant");
        assertThat(records.get(1).knownFields()).isNull();
    }

    @Test
    void testComputedColumnReplacingFieldIsKnownFromItsSource() throws Exception {
        String shardedKey = "{\"_id\": \"1\", \"region\": \"east\"}";
        List<CdcRecord> records =
                extract(
                        changeEvent("delete", null, shardedKey),
                        "_id,region,name",
                        "$._id,$.region,$.name",
                        "name=upper(_id)",
                        "region=upper(name)",
                        "prefix=substring(name,0,1)");

        assertThat(records.get(0).data())
                .containsEntry("name", "1")
                .containsEntry("region", null)
                .containsEntry("prefix", null);
        // Computed columns are evaluated from the source fields: name from _id, region and prefix
        // from the source field name, which the document key lacks. region replaces the key field.
        assertThat(records.get(0).knownFields()).containsExactlyInAnyOrder("_id", "name");
    }

    @Test
    void testComputedColumnOfComputedColumnIsKnown() throws Exception {
        List<CdcRecord> records =
                extract(
                        changeEvent("update", DOCUMENT, ID),
                        "_id,name",
                        "$._id,$.name",
                        "prefix=substring(_id,0,2)",
                        "pt=upper(prefix)");

        // pt references no configured field, so it reads NULL from the document and the key.
        assertThat(records.get(0).data()).containsEntry("prefix", "50").containsEntry("pt", null);
        assertThat(records.get(1).data()).containsEntry("prefix", "50").containsEntry("pt", null);
        assertThat(records.get(0).knownFields()).containsExactlyInAnyOrder("_id", "prefix", "pt");
    }

    @Test
    void testCaseInsensitiveComputedColumnReplacesDocumentKeyField() throws Exception {
        String document = "{\"_id\": \"1\", \"Region\": \"east\", \"name\": \"north\"}";
        String key = "{\"_id\": \"1\", \"Region\": \"east\"}";
        List<CdcRecord> records =
                extract(
                        changeEvent("update", document, key),
                        false,
                        "_id,Region,name",
                        "$._id,$.Region,$.name",
                        "region=upper(name)",
                        "region_copy=upper(Region)");

        assertThat(records)
                .extracting(CdcRecord::kind)
                .containsExactly(RowKind.DELETE, RowKind.INSERT);
        assertThat(records.get(0).data())
                .doesNotContainKey("Region")
                .containsEntry("region", null)
                .containsEntry("region_copy", "EAST");
        assertThat(records.get(0).knownFields()).containsExactlyInAnyOrder("_id", "region_copy");
        assertThat(records.get(1).data())
                .doesNotContainKey("Region")
                .containsEntry("region", "NORTH");
    }

    @Test
    void testComputedColumnReplacementUsesCatalogCaseFolding() throws Exception {
        String key = "{\"_id\": \"1\", \"\u0131\": \"east\"}";
        CdcRecord delete =
                extract(
                                changeEvent("delete", null, key),
                                false,
                                "_id,\u0131,name",
                                "$._id,$['\u0131'],$.name",
                                "i=upper(name)")
                        .get(0)
                        .fieldNameLowerCase();

        assertThat(delete.data()).containsEntry("\u0131", "east").containsEntry("i", null);
        assertThat(delete.knownFields()).containsExactlyInAnyOrder("_id", "\u0131");
    }

    @Test
    void testComputedRetractionChecksTheFieldUsedForEvaluation() throws Exception {
        String document = "{\"_id\": \"1\", \"i\": \"east\", \"\u0131\": \"west\"}";
        String key = "{\"_id\": \"1\", \"\u0131\": \"west\"}";
        List<CdcRecord> records =
                extract(
                        changeEvent("update", document, key),
                        false,
                        "_id,i,\u0131",
                        "$._id,$.i,$['\u0131']",
                        "pt=upper(i)");

        assertThat(records.get(0).data()).containsEntry("pt", null);
        assertThat(records.get(0).knownFields()).containsExactlyInAnyOrder("_id", "\u0131");
        assertThat(records.get(1).data()).containsEntry("pt", "EAST");
    }

    @ParameterizedTest
    @ValueSource(strings = {"delete", "update", "replace"})
    void testRejectsRetractionWithoutDocumentKey(String operation) {
        ObjectNode event = changeEvent(operation, FULL_DOCUMENT, null);
        assertThatIllegalArgumentException()
                .isThrownBy(() -> extract(event))
                .withMessageContaining("MongoDB " + operation + " event is missing documentKey");

        event.remove("documentKey");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> extract(event))
                .withMessageContaining("MongoDB " + operation + " event is missing documentKey");
    }

    @Test
    void testDocumentKeyReadsLikeTheDocument() throws Exception {
        // A shard key field holds a JSON null, two names hold a quote and a backslash, and a
        // nested shard key field appears in the document key under its dotted name.
        String document =
                "{\"_id\": \"1\", \"region\": null, \"a\\\"b\": 2, \"c\\\\\": 3,"
                        + " \"location\": {\"zone\": \"z1\"}}";
        String key =
                "{\"region\": null, \"a\\\"b\": 2, \"c\\\\\": 3, \"location.zone\": \"z1\","
                        + " \"_id\": \"1\"}";
        String fieldNames = "_id,region,doubleQuote,backslash,zone,dotted";
        String fieldPaths =
                "$._id,$.region,$['a\"b'],$['c\\\\'],$.location.zone,$['location.zone']";

        CdcRecord insert =
                extract(changeEvent("insert", document, key), fieldNames, fieldPaths).get(0);
        CdcRecord delete = extract(changeEvent("delete", null, key), fieldNames, fieldPaths).get(0);

        assertThat(insert.data())
                .containsEntry("region", "{}")
                .containsEntry("doubleQuote", "2")
                .containsEntry("backslash", "3")
                .containsEntry("zone", "z1")
                .containsEntry("dotted", null);
        // The nested shard key is not read from the key, so it is unknown and fails closed.
        Map<String, String> expected = new HashMap<>(insert.data());
        expected.put("zone", null);
        assertThat(delete.data()).isEqualTo(expected);
        assertThat(delete.knownFields())
                .containsExactlyInAnyOrder("_id", "region", "doubleQuote", "backslash");
    }

    @Test
    void testDocumentKeyIgnoresGlobalJsonPathOptions() throws Exception {
        String key = "{\"_id\": \"1\"}";
        com.jayway.jsonpath.Configuration.setDefaults(
                new com.jayway.jsonpath.Configuration.Defaults() {
                    private final com.jayway.jsonpath.Configuration base =
                            com.jayway.jsonpath.Configuration.builder().build();

                    @Override
                    public JsonProvider jsonProvider() {
                        return base.jsonProvider();
                    }

                    @Override
                    public Set<Option> options() {
                        return EnumSet.of(Option.DEFAULT_PATH_LEAF_TO_NULL);
                    }

                    @Override
                    public MappingProvider mappingProvider() {
                        return base.mappingProvider();
                    }
                });
        try {
            // A missing leaf reads as null with this option, which would look like a JSON null.
            CdcRecord delete = extract(changeEvent("delete", null, key)).get(0);
            assertThat(delete.data()).containsEntry("name", null);
            assertThat(delete.knownFields()).isEmpty();
        } finally {
            com.jayway.jsonpath.Configuration.setDefaults(null);
        }
    }

    @Test
    void testDynamicModeRetractionIsNotMarked() throws Exception {
        Configuration config = new Configuration();
        List<CdcRecord> records =
                extract(changeEvent("delete", null, ID), config, Collections.emptyList());

        assertThat(records).hasSize(1);
        assertThat(records.get(0).kind()).isEqualTo(RowKind.DELETE);
        assertThat(records.get(0).knownFields()).isNull();
    }

    private static List<CdcRecord> extract(JsonNode root) throws Exception {
        return extract(root, "_id,name", "$._id,$.name");
    }

    private static List<CdcRecord> extract(
            JsonNode root, String fieldNames, String fieldPaths, String... computedColumns)
            throws Exception {
        return extract(root, true, fieldNames, fieldPaths, computedColumns);
    }

    private static List<CdcRecord> extract(
            JsonNode root,
            boolean caseSensitive,
            String fieldNames,
            String fieldPaths,
            String... computedColumns)
            throws Exception {
        Configuration config = new Configuration();
        config.set(START_MODE, "specified");
        config.set(FIELD_NAME, fieldNames);
        config.set(PARSER_PATH, fieldPaths);
        List<String> names = Arrays.asList(fieldNames.split(","));
        List<DataField> fields =
                IntStream.range(0, names.size())
                        .mapToObj(i -> new DataField(i, names.get(i), DataTypes.STRING()))
                        .collect(Collectors.toList());
        return extract(
                root,
                config,
                buildComputedColumns(Arrays.asList(computedColumns), fields, caseSensitive));
    }

    private static List<CdcRecord> extract(
            JsonNode root, Configuration config, List<ComputedColumn> computedColumns)
            throws Exception {
        return new Mongo4VersionStrategy("db", "coll", computedColumns, config)
                .extractRecords(root).stream()
                        .map(RichCdcMultiplexRecord::toRichCdcRecord)
                        .map(RichCdcRecord::toCdcRecord)
                        .collect(Collectors.toList());
    }

    private static ObjectNode changeEvent(String op, String fullDocument, String documentKey) {
        ObjectNode root = JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.createObjectNode();
        root.put("operationType", op);
        if (fullDocument != null) {
            root.put("fullDocument", fullDocument);
        }
        root.put("documentKey", documentKey);
        return root;
    }
}
