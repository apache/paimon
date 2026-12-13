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

package org.apache.paimon.rest;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.function.FunctionChange;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.resource.Resource;
import org.apache.paimon.resource.ResourceType;
import org.apache.paimon.resource.ResourceVersion;
import org.apache.paimon.rest.requests.AlterDatabaseRequest;
import org.apache.paimon.rest.requests.AlterFunctionRequest;
import org.apache.paimon.rest.requests.AlterResourceRequest;
import org.apache.paimon.rest.requests.AlterTableRequest;
import org.apache.paimon.rest.requests.AlterViewRequest;
import org.apache.paimon.rest.requests.CreateDatabaseRequest;
import org.apache.paimon.rest.requests.CreateFunctionRequest;
import org.apache.paimon.rest.requests.CreatePartitionsRequest;
import org.apache.paimon.rest.requests.CreateResourceRequest;
import org.apache.paimon.rest.requests.CreateResourceVersionRequest;
import org.apache.paimon.rest.requests.CreateTableRequest;
import org.apache.paimon.rest.requests.CreateViewRequest;
import org.apache.paimon.rest.requests.DropPartitionsRequest;
import org.apache.paimon.rest.requests.ListPartitionsByFilterRequest;
import org.apache.paimon.rest.requests.RenameTableRequest;
import org.apache.paimon.rest.requests.RollbackTableRequest;
import org.apache.paimon.rest.requests.SetResourceVersionAliasRequest;
import org.apache.paimon.rest.requests.UpdateResourceVersionRequest;
import org.apache.paimon.rest.responses.AlterDatabaseResponse;
import org.apache.paimon.rest.responses.AuthTableQueryResponse;
import org.apache.paimon.rest.responses.ConfigResponse;
import org.apache.paimon.rest.responses.CreatePartitionsResponse;
import org.apache.paimon.rest.responses.DropPartitionsResponse;
import org.apache.paimon.rest.responses.ErrorResponse;
import org.apache.paimon.rest.responses.GetDatabaseResponse;
import org.apache.paimon.rest.responses.GetFunctionResponse;
import org.apache.paimon.rest.responses.GetResourceResponse;
import org.apache.paimon.rest.responses.GetResourceVersionResponse;
import org.apache.paimon.rest.responses.GetTableResponse;
import org.apache.paimon.rest.responses.GetTableTokenResponse;
import org.apache.paimon.rest.responses.GetViewResponse;
import org.apache.paimon.rest.responses.ListDatabasesResponse;
import org.apache.paimon.rest.responses.ListPartitionsResponse;
import org.apache.paimon.rest.responses.ListResourceVersionsResponse;
import org.apache.paimon.rest.responses.ListTablesResponse;
import org.apache.paimon.rest.responses.ListViewsResponse;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.Instant;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.view.ViewChange;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonProcessingException;

import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Test for {@link RESTApi} json. */
public class RESTApiJsonTest {

    @Test
    public void configResponseParseTest() throws Exception {
        String confKey = "a";
        Map<String, String> conf = new HashMap<>();
        conf.put(confKey, "b");
        ConfigResponse response = new ConfigResponse(conf, conf);
        String responseStr = RESTApi.toJson(response);
        ConfigResponse parseData = RESTApi.fromJson(responseStr, ConfigResponse.class);
        assertEquals(conf.get(confKey), parseData.getDefaults().get(confKey));
    }

    @Test
    public void errorResponseParseTest() throws Exception {
        String message = "message";
        Integer code = 400;
        ErrorResponse response = new ErrorResponse(null, null, message, code);
        String responseStr = RESTApi.toJson(response);
        ErrorResponse parseData = RESTApi.fromJson(responseStr, ErrorResponse.class);
        assertEquals(message, parseData.getMessage());
        assertEquals(code, parseData.getCode());
    }

    @Test
    public void createDatabaseRequestParseTest() throws Exception {
        String name = MockRESTMessage.databaseName();
        CreateDatabaseRequest request = MockRESTMessage.createDatabaseRequest(name);
        String requestStr = RESTApi.toJson(request);
        CreateDatabaseRequest parseData = RESTApi.fromJson(requestStr, CreateDatabaseRequest.class);
        assertEquals(request.getName(), parseData.getName());
        assertEquals(request.getOptions().size(), parseData.getOptions().size());
    }

    @Test
    public void getDatabaseResponseParseTest() throws Exception {
        String name = MockRESTMessage.databaseName();
        GetDatabaseResponse response = MockRESTMessage.getDatabaseResponse(name);
        String responseStr = RESTApi.toJson(response);
        GetDatabaseResponse parseData = RESTApi.fromJson(responseStr, GetDatabaseResponse.class);
        assertEquals(name, parseData.getName());
        assertEquals(response.getOptions().size(), parseData.getOptions().size());
    }

    @Test
    public void listDatabaseResponseParseTest() throws Exception {
        String name = MockRESTMessage.databaseName();
        ListDatabasesResponse response = MockRESTMessage.listDatabasesResponse(name);
        String responseStr = RESTApi.toJson(response);
        ListDatabasesResponse parseData =
                RESTApi.fromJson(responseStr, ListDatabasesResponse.class);
        assertEquals(response.getDatabases().size(), parseData.getDatabases().size());
        assertEquals(name, parseData.getDatabases().get(0));
    }

    @Test
    public void alterDatabaseRequestParseTest() throws Exception {
        AlterDatabaseRequest request = MockRESTMessage.alterDatabaseRequest();
        String requestStr = RESTApi.toJson(request);
        AlterDatabaseRequest parseData = RESTApi.fromJson(requestStr, AlterDatabaseRequest.class);
        assertEquals(request.getRemovals().size(), parseData.getRemovals().size());
        assertEquals(request.getUpdates().size(), parseData.getUpdates().size());
    }

    @Test
    public void alterDatabaseResponseParseTest() throws Exception {
        AlterDatabaseResponse response = MockRESTMessage.alterDatabaseResponse();
        String responseStr = RESTApi.toJson(response);
        AlterDatabaseResponse parseData =
                RESTApi.fromJson(responseStr, AlterDatabaseResponse.class);
        assertEquals(response.getRemoved().size(), parseData.getRemoved().size());
        assertEquals(response.getUpdated().size(), parseData.getUpdated().size());
        assertEquals(response.getMissing().size(), parseData.getMissing().size());
    }

    @Test
    public void createTableRequestParseTest() throws Exception {
        CreateTableRequest request = MockRESTMessage.createTableRequest("t1");
        String requestStr = RESTApi.toJson(request);
        CreateTableRequest parseData = RESTApi.fromJson(requestStr, CreateTableRequest.class);
        assertEquals(request.getIdentifier(), parseData.getIdentifier());
        assertEquals(request.getSchema(), parseData.getSchema());
    }

    // This test is to guarantee the compatibility of field name in RESTCatalog.
    @Test
    public void dataFieldParseTest() throws Exception {
        int id = 1;
        String name = "col1";
        IntType type = DataTypes.INT();
        String descStr = "desc";
        String defaultValue = "42";
        String dataFieldStr =
                String.format(
                        "{\"id\": %d,\"name\":\"%s\",\"type\":\"%s\","
                                + "\"description\":\"%s\",\"defaultValue\":\"%s\"}",
                        id, name, type, descStr, defaultValue);
        DataField parseData = RESTApi.fromJson(dataFieldStr, DataField.class);
        assertEquals(id, parseData.id());
        assertEquals(name, parseData.name());
        assertEquals(type, parseData.type());
        assertEquals(descStr, parseData.description());
        assertEquals(defaultValue, parseData.defaultValue());

        DataField field = new DataField(id, name, type, descStr, defaultValue);
        assertEquals(field, RESTApi.fromJson(RESTApi.toJson(field), DataField.class));
    }

    @Test
    public void providerFacingTypeAndChangeJsonShapeTest() throws Exception {
        DataField vectorField =
                new DataField(2, "embedding", DataTypes.VECTOR(3, DataTypes.FLOAT()));
        Map<?, ?> vectorJson = RESTApi.fromJson(RESTApi.toJson(vectorField), Map.class);
        Map<?, ?> vectorType = (Map<?, ?>) vectorJson.get("type");
        assertEquals("VECTOR", vectorType.get("type"));
        assertEquals("FLOAT", vectorType.get("element"));
        assertEquals(3, vectorType.get("length"));

        assertEquals(
                Collections.singletonMap("action", "dropPrimaryKey"),
                RESTApi.fromJson(RESTApi.toJson(SchemaChange.dropPrimaryKey()), Map.class));

        Map<String, Object> expectedViewComment = new HashMap<>();
        expectedViewComment.put("action", "updateComment");
        expectedViewComment.put("comment", "new comment");
        assertEquals(
                expectedViewComment,
                RESTApi.fromJson(
                        RESTApi.toJson(ViewChange.updateComment("new comment")), Map.class));
    }

    @Test
    public void nullableCommentChangesJsonShapeTest() throws Exception {
        Map<String, Object> expected = new HashMap<>();
        expected.put("action", "updateComment");
        expected.put("comment", null);

        assertEquals(
                expected,
                RESTApi.fromJson(RESTApi.toJson(SchemaChange.updateComment(null)), Map.class));
        assertEquals(
                expected,
                RESTApi.fromJson(RESTApi.toJson(ViewChange.updateComment(null)), Map.class));
        assertEquals(
                expected,
                RESTApi.fromJson(RESTApi.toJson(FunctionChange.updateComment(null)), Map.class));
    }

    @Test
    public void renameTableRequestParseTest() throws Exception {
        RenameTableRequest request = MockRESTMessage.renameRequest("t1", "t2");
        String requestStr = RESTApi.toJson(request);
        RenameTableRequest parseData = RESTApi.fromJson(requestStr, RenameTableRequest.class);
        assertEquals(request.getSource(), parseData.getSource());
        assertEquals(request.getDestination(), parseData.getDestination());
    }

    @Test
    public void getTableResponseParseTest() throws Exception {
        GetTableResponse response = MockRESTMessage.getTableResponse();
        String responseStr = RESTApi.toJson(response);
        GetTableResponse parseData = RESTApi.fromJson(responseStr, GetTableResponse.class);
        assertEquals(response.getSchemaId(), parseData.getSchemaId());
        assertEquals(response.getSchema(), parseData.getSchema());
    }

    @Test
    public void listTablesResponseParseTest() throws Exception {
        ListTablesResponse response = MockRESTMessage.listTablesResponse();
        String responseStr = RESTApi.toJson(response);
        ListTablesResponse parseData = RESTApi.fromJson(responseStr, ListTablesResponse.class);
        assertEquals(response.getTables(), parseData.getTables());
    }

    @Test
    public void alterTableRequestParseTest() throws Exception {
        AlterTableRequest request = MockRESTMessage.alterTableRequest();
        String requestStr = RESTApi.toJson(request);
        AlterTableRequest parseData = RESTApi.fromJson(requestStr, AlterTableRequest.class);
        assertEquals(parseData.getChanges().size(), parseData.getChanges().size());
    }

    @Test
    public void listPartitionsResponseParseTest() throws Exception {
        ListPartitionsResponse response = MockRESTMessage.listPartitionsResponse();
        String responseStr = RESTApi.toJson(response);
        ListPartitionsResponse parseData =
                RESTApi.fromJson(responseStr, ListPartitionsResponse.class);
        assertEquals(
                response.getPartitions().get(0).fileCount(),
                parseData.getPartitions().get(0).fileCount());
    }

    @Test
    public void listPartitionsByFilterRequestJsonShapeTest() throws Exception {
        ListPartitionsByFilterRequest request =
                new ListPartitionsByFilterRequest("filter-json", "dt=2026%", 2, "p2");
        String json = RESTApi.toJson(request);

        Map<String, Object> expected = new HashMap<>();
        expected.put("filter", "filter-json");
        expected.put("partitionNamePattern", "dt=2026%");
        expected.put("maxResults", 2);
        expected.put("pageToken", "p2");
        assertEquals(expected, RESTApi.fromJson(json, Map.class));
        ListPartitionsByFilterRequest parsed =
                RESTApi.fromJson(json, ListPartitionsByFilterRequest.class);
        assertEquals(request.getFilter(), parsed.getFilter());
        assertEquals(request.getPartitionNamePattern(), parsed.getPartitionNamePattern());
        assertEquals(request.getMaxResults(), parsed.getMaxResults());
        assertEquals(request.getPageToken(), parsed.getPageToken());

        assertEquals(
                Collections.singletonMap("filter", "filter-json"),
                RESTApi.fromJson(
                        RESTApi.toJson(
                                new ListPartitionsByFilterRequest("filter-json", null, null, null)),
                        Map.class));
    }

    @Test
    public void listPartitionsByFilterRequestPreservesTemporalAndDecimalLiterals()
            throws Exception {
        // A partition filter reaches the server as JsonSerdeUtil.toFlatJson(predicate) carried in
        // the request's filter field. DATE/TIME/TIMESTAMP/TIMESTAMP_LTZ/DECIMAL literals travel as
        // strings; assert they survive the full request round-trip that a server parses, including
        // a decimal with more significant digits than a double can hold.
        PredicateBuilder builder =
                new PredicateBuilder(
                        RowType.of(
                                DataTypes.DATE(),
                                DataTypes.TIME(3),
                                DataTypes.TIMESTAMP(6),
                                DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9),
                                DataTypes.DECIMAL(38, 18)));
        Predicate predicate =
                PredicateBuilder.and(
                        builder.equal(0, (int) java.time.LocalDate.of(2026, 1, 15).toEpochDay()),
                        builder.equal(1, 45_296_789), // 12:34:56.789
                        builder.equal(
                                2,
                                Timestamp.fromLocalDateTime(
                                        java.time.LocalDateTime.of(
                                                2026, 1, 15, 12, 34, 56, 789_000_000))),
                        builder.equal(
                                3,
                                Timestamp.fromInstant(
                                        java.time.Instant.parse("2026-01-15T04:34:56.789Z"))),
                        builder.equal(
                                4,
                                Decimal.fromBigDecimal(
                                        new java.math.BigDecimal(
                                                "12345678901234567890.123456789012345678"),
                                        38,
                                        18)));

        ListPartitionsByFilterRequest request =
                new ListPartitionsByFilterRequest(
                        JsonSerdeUtil.toFlatJson(predicate), "dt=2026%", 2, null);
        ListPartitionsByFilterRequest parsed =
                RESTApi.fromJson(RESTApi.toJson(request), ListPartitionsByFilterRequest.class);
        Predicate serverSide = JsonSerdeUtil.fromJson(parsed.getFilter(), Predicate.class);

        assertEquals(predicate, serverSide);
    }

    @Test
    public void createPartitionsResponseParseTest() throws Exception {
        Map<String, String> created = new HashMap<>();
        created.put("dt", "20260714");
        created.put("region", "cn");
        Map<String, String> existed = new HashMap<>();
        existed.put("dt", "20260713");
        existed.put("region", "us");
        CreatePartitionsResponse response =
                new CreatePartitionsResponse(
                        Collections.singletonList(created), Collections.singletonList(existed));
        CreatePartitionsResponse parsed =
                RESTApi.fromJson(RESTApi.toJson(response), CreatePartitionsResponse.class);

        assertEquals(Collections.singletonList(created), parsed.getCreated());
        assertEquals(Collections.singletonList(existed), parsed.getExisted());
    }

    @Test
    public void createPartitionsRequestParseTest() throws Exception {
        String requestWithoutIgnoreIfExists = "{\"partitionSpecs\":[{\"dt\":\"20260715\"}]}";
        CreatePartitionsRequest defaultRequest =
                RESTApi.fromJson(requestWithoutIgnoreIfExists, CreatePartitionsRequest.class);

        assertEquals(
                Collections.singletonList(Collections.singletonMap("dt", "20260715")),
                defaultRequest.getPartitionSpecs());
        assertTrue(defaultRequest.ignoreIfExists());

        CreatePartitionsRequest explicitRequest =
                new CreatePartitionsRequest(defaultRequest.getPartitionSpecs(), false);
        String explicitRequestJson = RESTApi.toJson(explicitRequest);
        assertTrue(explicitRequestJson.contains("\"partitionSpecs\""));
        assertFalse(explicitRequestJson.contains("\"specs\""));
        assertTrue(explicitRequestJson.contains("\"ignoreIfExists\":false"));

        CreatePartitionsRequest parsedExplicitRequest =
                RESTApi.fromJson(explicitRequestJson, CreatePartitionsRequest.class);
        assertFalse(parsedExplicitRequest.ignoreIfExists());

        // A client that reports nothing sends neither field, so an older server sees exactly the
        // request it saw before.
        assertFalse(explicitRequestJson.contains("partitionStatistics"));
        assertFalse(explicitRequestJson.contains("replaceStatistics"));
        assertNull(defaultRequest.getPartitionStatistics());
        assertNull(defaultRequest.replaceStatistics());
    }

    @Test
    public void createPartitionsRequestPreservesOptionsTest() throws Exception {
        String json =
                "{\"partitionSpecs\":[{\"dt\":\"20260901\"},{\"dt\":\"20260902\"}],"
                        + "\"partitionOptions\":[{},"
                        + "{\"path\":\"oss://archive-bucket/table/dt=20260902\","
                        + "\"owner\":\"data-platform\"}]}";

        CreatePartitionsRequest request = RESTApi.fromJson(json, CreatePartitionsRequest.class);
        Map<?, ?> serialized = RESTApi.fromJson(RESTApi.toJson(request), Map.class);
        Map<String, String> customOptions = new HashMap<>();
        customOptions.put("path", "oss://archive-bucket/table/dt=20260902");
        customOptions.put("owner", "data-platform");

        assertEquals(
                Arrays.asList(Collections.emptyMap(), customOptions),
                serialized.get("partitionOptions"));
    }

    @Test
    public void createPartitionsRequestCarriesPartitionLocationsTest() throws Exception {
        Map<String, String> returningSpec = Collections.singletonMap("dt", "20260901");
        Map<String, String> untouchedSpec = Collections.singletonMap("dt", "20260902");
        Map<String, String> defaultDirectory =
                Collections.singletonMap("path", "file:/warehouse/db/table/dt=20260901");
        PartitionStatistics replacement =
                new PartitionStatistics(returningSpec, 0L, 0L, 0L, 1756684800000L, -1);
        CreatePartitionsRequest request =
                new CreatePartitionsRequest(
                        Arrays.asList(returningSpec, untouchedSpec),
                        true,
                        Collections.singletonList(replacement),
                        true,
                        Arrays.asList(defaultDirectory, Collections.emptyMap()));

        String json = RESTApi.toJson(request);
        CreatePartitionsRequest parsed = RESTApi.fromJson(json, CreatePartitionsRequest.class);
        Map<?, ?> wireObject = RESTApi.fromJson(json, Map.class);

        // Naming the partition's own default directory is how a request asks for it back; an
        // absent path leaves the stored location alone.
        assertTrue(json.contains("\"path\":\"file:/warehouse/db/table/dt=20260901\""));
        assertEquals(
                Arrays.asList(defaultDirectory, Collections.emptyMap()),
                parsed.getPartitionOptions());
        assertEquals(5, wireObject.size());
        assertTrue(wireObject.containsKey("partitionSpecs"));
        assertTrue(wireObject.containsKey("ignoreIfExists"));
        assertTrue(wireObject.containsKey("partitionStatistics"));
        assertTrue(wireObject.containsKey("replaceStatistics"));
        assertTrue(wireObject.containsKey("partitionOptions"));
    }

    @Test
    public void createPartitionsRequestRejectsNullMapsKeysAndValuesTest() {
        List<Map<String, String>> specs =
                Arrays.asList(
                        Collections.singletonMap("dt", "20260901"),
                        Collections.singletonMap("dt", "20260902"));

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new CreatePartitionsRequest(
                                specs,
                                true,
                                null,
                                null,
                                Arrays.asList(null, Collections.emptyMap())));

        Map<String, String> nullValue = new HashMap<>();
        nullValue.put("path", null);
        nullValue.put("owner", null);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new CreatePartitionsRequest(
                                specs,
                                true,
                                Collections.singletonList(
                                        new PartitionStatistics(
                                                specs.get(1), 0L, 0L, 0L, 1756684800000L, -1)),
                                true,
                                Arrays.asList(Collections.emptyMap(), nullValue)));

        Map<String, String> nullKey = new HashMap<>();
        nullKey.put(null, "value");
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new CreatePartitionsRequest(
                                specs,
                                true,
                                null,
                                null,
                                Arrays.asList(Collections.emptyMap(), nullKey)));
    }

    @Test
    public void createPartitionsRequestCarriesStatisticsTest() throws Exception {
        Map<String, String> spec = Collections.singletonMap("dt", "20260728");
        PartitionStatistics statistics =
                new PartitionStatistics(spec, 7L, 4096L, 2L, 1753660800000L, -1);
        CreatePartitionsRequest request =
                new CreatePartitionsRequest(
                        Collections.singletonList(spec),
                        true,
                        Collections.singletonList(statistics),
                        true);

        String json = RESTApi.toJson(request);
        // Asserted literally: renaming both ends together would keep every parse below passing.
        assertTrue(json.contains("\"partitionStatistics\""));
        assertTrue(json.contains("\"replaceStatistics\":true"));
        // How the client treats its own request; the server is not told and would reject the
        // field. It is a getter on a serialized type, so it only stays off the wire on purpose.
        assertFalse(json.contains("retrySafe"));

        CreatePartitionsRequest parsed = RESTApi.fromJson(json, CreatePartitionsRequest.class);
        assertEquals(Boolean.TRUE, parsed.replaceStatistics());
        assertEquals(Collections.singletonList(statistics), parsed.getPartitionStatistics());

        // An unknown field stays unknown across the wire rather than turning into a zero.
        PartitionStatistics unknown = PartitionStatistics.unknown(spec);
        CreatePartitionsRequest unknownRequest =
                new CreatePartitionsRequest(
                        Collections.singletonList(spec),
                        true,
                        Collections.singletonList(unknown),
                        false);
        PartitionStatistics parsedUnknown =
                RESTApi.fromJson(RESTApi.toJson(unknownRequest), CreatePartitionsRequest.class)
                        .getPartitionStatistics()
                        .get(0);
        assertFalse(PartitionStatistics.isKnown(parsedUnknown.recordCount()));
        assertFalse(PartitionStatistics.isKnown(parsedUnknown.fileCount()));
    }

    @Test
    public void dropPartitionsResponseParseTest() throws Exception {
        Map<String, String> dropped = new HashMap<>();
        dropped.put("dt", "20260714");
        dropped.put("region", "cn");
        Map<String, String> missing = new HashMap<>();
        missing.put("dt", "20260713");
        missing.put("region", "us");
        DropPartitionsResponse response =
                new DropPartitionsResponse(
                        Collections.singletonList(dropped), Collections.singletonList(missing));
        DropPartitionsResponse parsed =
                RESTApi.fromJson(RESTApi.toJson(response), DropPartitionsResponse.class);

        assertEquals(Collections.singletonList(dropped), parsed.getDropped());
        assertEquals(Collections.singletonList(missing), parsed.getMissing());
    }

    @Test
    public void dropPartitionsRequestParseTest() throws Exception {
        String requestWithoutIgnoreIfNotExists = "{\"partitionSpecs\":[{\"dt\":\"20260715\"}]}";
        DropPartitionsRequest defaultRequest =
                RESTApi.fromJson(requestWithoutIgnoreIfNotExists, DropPartitionsRequest.class);

        assertEquals(
                Collections.singletonList(Collections.singletonMap("dt", "20260715")),
                defaultRequest.getPartitionSpecs());
        assertTrue(defaultRequest.ignoreIfNotExists());

        DropPartitionsRequest explicitRequest =
                new DropPartitionsRequest(defaultRequest.getPartitionSpecs(), false);
        String explicitRequestJson = RESTApi.toJson(explicitRequest);
        assertTrue(explicitRequestJson.contains("\"partitionSpecs\""));
        assertTrue(explicitRequestJson.contains("\"ignoreIfNotExists\":false"));

        DropPartitionsRequest parsedExplicitRequest =
                RESTApi.fromJson(explicitRequestJson, DropPartitionsRequest.class);
        assertFalse(parsedExplicitRequest.ignoreIfNotExists());
    }

    @Test
    public void createViewRequestParseTest() throws Exception {
        CreateViewRequest request = MockRESTMessage.createViewRequest("t1");
        String requestStr = RESTApi.toJson(request);
        CreateViewRequest parseData = RESTApi.fromJson(requestStr, CreateViewRequest.class);
        assertEquals(request.getIdentifier(), parseData.getIdentifier());
        assertEquals(request.getSchema(), parseData.getSchema());
    }

    @Test
    public void getViewResponseParseTest() throws Exception {
        GetViewResponse response = MockRESTMessage.getViewResponse();
        String responseStr = RESTApi.toJson(response);
        GetViewResponse parseData = RESTApi.fromJson(responseStr, GetViewResponse.class);
        assertEquals(response.getId(), parseData.getId());
        assertEquals(response.getName(), parseData.getName());
        assertEquals(response.getSchema(), parseData.getSchema());
    }

    @Test
    public void listViewsResponseParseTest() throws Exception {
        ListViewsResponse response = MockRESTMessage.listViewsResponse();
        String responseStr = RESTApi.toJson(response);
        ListViewsResponse parseData = RESTApi.fromJson(responseStr, ListViewsResponse.class);
        assertEquals(response.getViews(), parseData.getViews());
    }

    @Test
    public void getTableTokenResponseParseTest() throws Exception {
        GetTableTokenResponse response = MockRESTMessage.getTableCredentialsResponse();
        String responseStr = RESTApi.toJson(response);
        GetTableTokenResponse parseData =
                RESTApi.fromJson(responseStr, GetTableTokenResponse.class);
        assertEquals(response.getToken(), parseData.getToken());
        assertEquals(response.getExpiresAtMillis(), parseData.getExpiresAtMillis());
    }

    @Test
    public void rollbackTableRequestParseTest() throws Exception {
        Long snapshotId = 123L;
        String tagName = "tagName";
        RollbackTableRequest rollbackTableRequestBySnapshot =
                MockRESTMessage.rollbackTableRequestBySnapshot(snapshotId);
        String rollbackTableRequestBySnapshotStr = RESTApi.toJson(rollbackTableRequestBySnapshot);
        Map<?, ?> rollbackJson = RESTApi.fromJson(rollbackTableRequestBySnapshotStr, Map.class);
        Map<?, ?> instantJson = (Map<?, ?>) rollbackJson.get("instant");
        assertEquals("snapshot", instantJson.get("type"));
        Instant.SnapshotInstant rollbackTableRequestParseData =
                (Instant.SnapshotInstant)
                        RESTApi.fromJson(
                                        rollbackTableRequestBySnapshotStr,
                                        RollbackTableRequest.class)
                                .getInstant();
        assertTrue(rollbackTableRequestParseData.getSnapshotId() == snapshotId);
        RollbackTableRequest rollbackTableRequestByTag =
                MockRESTMessage.rollbackTableRequestByTag(tagName);
        String rollbackTableRequestByTagStr = RESTApi.toJson(rollbackTableRequestByTag);
        Instant.TagInstant rollbackTableRequestByTagParseData =
                (Instant.TagInstant)
                        RESTApi.fromJson(rollbackTableRequestByTagStr, RollbackTableRequest.class)
                                .getInstant();
        assertEquals(rollbackTableRequestByTagParseData.getTagName(), tagName);
    }

    @Test
    public void alterViewRequestParseTest() throws Exception {
        AlterViewRequest request = MockRESTMessage.alterViewRequest();
        String requestStr = RESTApi.toJson(request);
        AlterViewRequest parseData = RESTApi.fromJson(requestStr, AlterViewRequest.class);
        assertEquals(parseData.viewChanges().size(), request.viewChanges().size());
        for (int i = 0; i < request.viewChanges().size(); i++) {
            assertEquals(parseData.viewChanges().get(i), request.viewChanges().get(i));
        }
    }

    @Test
    public void getFunctionResponseParseTest() throws Exception {
        GetFunctionResponse response = MockRESTMessage.getFunctionResponse();
        String responseStr = RESTApi.toJson(response);
        GetFunctionResponse parseData = RESTApi.fromJson(responseStr, GetFunctionResponse.class);
        assertEquals(response.uuid(), parseData.uuid());
    }

    @Test
    public void createFunctionRequestParseTest() throws JsonProcessingException {
        CreateFunctionRequest request = MockRESTMessage.createFunctionRequest();
        String requestStr = RESTApi.toJson(request);
        CreateFunctionRequest parseData = RESTApi.fromJson(requestStr, CreateFunctionRequest.class);
        assertEquals(parseData.name(), request.name());
    }

    @Test
    public void alterFunctionRequestParseTest() throws JsonProcessingException {
        AlterFunctionRequest request = MockRESTMessage.alterFunctionRequest();
        String requestStr = RESTApi.toJson(request);
        AlterFunctionRequest parseData = RESTApi.fromJson(requestStr, AlterFunctionRequest.class);
        assertEquals(parseData.changes().size(), request.changes().size());
    }

    @Test
    public void getResourceResponseParseTest() throws Exception {
        GetResourceResponse response = MockRESTMessage.getResourceResponse();
        String responseStr = RESTApi.toJson(response);
        GetResourceResponse parseData = RESTApi.fromJson(responseStr, GetResourceResponse.class);
        assertEquals(response.name(), parseData.name());
        assertEquals(response.comment(), parseData.comment());
        assertEquals(response.uri(), parseData.uri());
        assertEquals(response.size(), parseData.size());
        assertEquals(response.lastModifiedTime(), parseData.lastModifiedTime());
        assertEquals(response.resourceType(), parseData.resourceType());
    }

    @Test
    public void createResourceRequestParseTest() throws JsonProcessingException {
        CreateResourceRequest request = MockRESTMessage.createResourceRequest();
        String requestStr = RESTApi.toJson(request);
        CreateResourceRequest parseData = RESTApi.fromJson(requestStr, CreateResourceRequest.class);
        assertEquals(request.name(), parseData.name());
        assertEquals(request.comment(), parseData.comment());
        assertEquals(request.resourceType(), parseData.resourceType());
    }

    @Test
    public void alterResourceRequestParseTest() throws JsonProcessingException {
        AlterResourceRequest request = MockRESTMessage.alterResourceRequest();
        String requestStr = RESTApi.toJson(request);
        AlterResourceRequest parseData = RESTApi.fromJson(requestStr, AlterResourceRequest.class);
        assertEquals(request.changes().size(), parseData.changes().size());
        for (int i = 0; i < request.changes().size(); i++) {
            assertEquals(request.changes().get(i), parseData.changes().get(i));
        }
    }

    @Test
    public void resourceVersionProtocolCompatibilityTest() throws Exception {
        CreateResourceRequest old =
                RESTApi.fromJson(
                        "{\"name\":\"weights.bin\",\"comment\":null,\"uri\":\"/a\",\"resourceType\":\"file\"}",
                        CreateResourceRequest.class);
        assertEquals("weights.bin", old.name());
        CreateResourceRequest create = new CreateResourceRequest("weights.bin", "c", "file");
        org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode encoded =
                RESTApi.OBJECT_MAPPER.readTree(RESTApi.toJson(create));
        assertEquals(3, encoded.size());
        assertFalse(encoded.has("uri"));
        assertFalse(encoded.has("size"));
        assertFalse(encoded.has("lastModifiedTime"));
        assertFalse(encoded.has("alias"));
        CreateResourceVersionRequest version =
                RESTApi.fromJson(
                        RESTApi.toJson(
                                new CreateResourceVersionRequest("release-b", "/b", 11L, 20L)),
                        CreateResourceVersionRequest.class);
        assertFalse(RESTApi.OBJECT_MAPPER.readTree(RESTApi.toJson(version)).has("version"));
        assertEquals("release-b", version.alias());
        UpdateResourceVersionRequest file =
                RESTApi.fromJson(
                        RESTApi.toJson(new UpdateResourceVersionRequest("/b", -1, -1)),
                        UpdateResourceVersionRequest.class);
        assertEquals(-1, file.size());
        assertEquals(
                RESTApi.OBJECT_MAPPER.readTree(
                        "{\"uri\":\"/b\",\"size\":-1,\"lastModifiedTime\":-1}"),
                RESTApi.OBJECT_MAPPER.readTree(RESTApi.toJson(file)));
        assertEquals("/b", version.uri());
        assertEquals(11L, version.size());
        assertFalse(RESTApi.toJson(version).contains("requestId"));
        assertFalse(RESTApi.toJson(create).contains("requestId"));
        assertFalse(RESTApi.toJson(file).contains("requestId"));
        GetResourceVersionResponse response =
                new GetResourceVersionResponse(
                        "weights.bin",
                        "c",
                        "/a",
                        42,
                        10,
                        "file",
                        "owner",
                        1,
                        "owner",
                        1,
                        "owner",
                        7,
                        "release-a");
        GetResourceVersionResponse roundTrip =
                RESTApi.fromJson(RESTApi.toJson(response), GetResourceVersionResponse.class);
        assertEquals(7, roundTrip.version());
        assertEquals("release-a", roundTrip.alias());
        GetResourceResponse legacy =
                RESTApi.fromJson(RESTApi.toJson(response), GetResourceResponse.class);
        assertEquals("/a", legacy.uri());
        ListResourceVersionsResponse page =
                new ListResourceVersionsResponse(
                        java.util.Collections.singletonList(response), "7");
        ListResourceVersionsResponse result =
                RESTApi.fromJson(RESTApi.toJson(page), ListResourceVersionsResponse.class);
        assertEquals(7, result.data().get(0).version());
        assertEquals("7", result.getNextPageToken());
    }

    @Test
    public void resourceVersionOptionalAliasTest() throws Exception {
        CreateResourceVersionRequest request =
                RESTApi.fromJson(
                        "{\"uri\":\"/a\",\"size\":5,\"lastModifiedTime\":10}",
                        CreateResourceVersionRequest.class);
        assertNull(request.alias());
        Identifier id = Identifier.create("demo", "weights.bin");
        Resource file =
                Resource.toResource(
                        ResourceType.FILE, id, "comment", "/a", 5L, 10L, LocalFileIO.create());
        ResourceVersion version = new ResourceVersion(id, 0, null, file);
        GetResourceVersionResponse parsed =
                RESTApi.fromJson(RESTApi.toJson(version), GetResourceVersionResponse.class);
        assertNull(parsed.alias());
        assertEquals(0, parsed.version());
        assertThrows(
                org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonProcessingException
                        .class,
                () ->
                        RESTApi.fromJson(
                                "{\"uri\":\"/a\",\"resourceType\":\"file\"}",
                                GetResourceVersionResponse.class));
        assertEquals("/a", parsed.uri());
        assertEquals(5L, parsed.size());
        assertEquals(10L, parsed.lastModifiedTime());
        assertEquals("file", parsed.resourceType());
        assertEquals("comment", parsed.comment());
        SetResourceVersionAliasRequest alias =
                RESTApi.fromJson(
                        RESTApi.toJson(new SetResourceVersionAliasRequest("release-a")),
                        SetResourceVersionAliasRequest.class);
        assertEquals("release-a", alias.alias());
        ResourcePaths paths = new ResourcePaths("demo");
        assertTrue(
                paths.resourceVersionByAlias("db", "weights.bin", "release-a")
                        .endsWith("/resources/weights.bin/aliases/release-a"));
        assertTrue(
                paths.resourceVersionAlias("db", "weights.bin", 7)
                        .endsWith("/resources/weights.bin/versions/7/aliases"));
    }

    @Test
    public void authTableQueryResponseParseTest() throws Exception {
        AuthTableQueryResponse response = MockRESTMessage.authTableQueryResponse();
        String responseStr = RESTApi.toJson(response);
        AuthTableQueryResponse parseData =
                RESTApi.fromJson(responseStr, AuthTableQueryResponse.class);
        assertEquals(response.filter(), parseData.filter());
        assertEquals(response.columnMasking(), parseData.columnMasking());
    }
}
