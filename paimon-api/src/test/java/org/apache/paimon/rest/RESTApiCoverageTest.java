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
import org.apache.paimon.catalog.ModelField;
import org.apache.paimon.catalog.ProviderModelDefinition;
import org.apache.paimon.function.Function;
import org.apache.paimon.function.FunctionImpl;
import org.apache.paimon.management.DataPolicy;
import org.apache.paimon.management.ListPermissionsRequest;
import org.apache.paimon.management.ListPoliciesRequest;
import org.apache.paimon.management.PermissionAssignment;
import org.apache.paimon.management.PermissionResource;
import org.apache.paimon.management.ResourceType;
import org.apache.paimon.management.RowFilter;
import org.apache.paimon.options.Options;
import org.apache.paimon.resource.Resource;
import org.apache.paimon.resource.ResourceFileSpec;
import org.apache.paimon.rest.requests.CreateModelRequest;
import org.apache.paimon.rest.responses.ErrorResponse;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.view.SemanticViewDefinition;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Parameter;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;

import static org.apache.paimon.options.CatalogOptions.WAREHOUSE;
import static org.apache.paimon.rest.RESTCatalogInternalOptions.PREFIX;
import static org.apache.paimon.rest.RESTCatalogOptions.DLF_ACCESS_KEY_ID;
import static org.apache.paimon.rest.RESTCatalogOptions.DLF_ACCESS_KEY_SECRET;
import static org.apache.paimon.rest.RESTCatalogOptions.DLF_REGION;
import static org.apache.paimon.rest.RESTCatalogOptions.DLF_SIGNING_ALGORITHM;
import static org.apache.paimon.rest.RESTCatalogOptions.TOKEN_PROVIDER;
import static org.apache.paimon.rest.RESTCatalogOptions.URI;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Every request {@link RESTApi} sends must be in the OpenAPI spec and carry an openapi-v4 action.
 */
class RESTApiCoverageTest {

    /** RESTApi methods with no entry in DLFOpenApiActions; they are signed without an action. */
    private static final Set<String> WITHOUT_ACTION = Collections.emptySet();

    /** A value per parameter type; "SELECT" is valid both as a name and as an access. */
    private static final Map<Class<?>, Object> ARGUMENTS = arguments();

    private final List<String[]> requests = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private Options options;

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/v1/",
                exchange -> {
                    requests.add(
                            new String[] {
                                exchange.getRequestMethod(),
                                exchange.getRequestURI().getRawPath(),
                                exchange.getRequestHeaders().getFirst("x-acs-action")
                            });
                    byte[] data = "{}".getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, data.length);
                    exchange.getResponseBody().write(data);
                    exchange.close();
                });
        server.start();

        options = new Options();
        options.set(URI, "http://127.0.0.1:" + server.getAddress().getPort());
        options.set(PREFIX, "clg-paimon-1");
        options.set(TOKEN_PROVIDER, "dlf");
        options.set(DLF_ACCESS_KEY_ID, "ak");
        options.set(DLF_ACCESS_KEY_SECRET, "sk");
        options.set(DLF_REGION, "cn-hangzhou");
        options.set(DLF_SIGNING_ALGORITHM, "openapi-v4");
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    /** A new REST call fails here until it is added to DLFOpenApiActions or WITHOUT_ACTION. */
    @Test
    void testEveryRequestCarriesAnAction() throws Exception {
        Map<String, List<String>> withoutAction = new TreeMap<>();
        sendEveryRequest()
                .forEach(
                        (name, sent) -> {
                            for (String[] request : sent) {
                                if (request[2] == null) {
                                    withoutAction
                                            .computeIfAbsent(name, k -> new ArrayList<>())
                                            .add(request[0] + " " + request[1]);
                                }
                            }
                        });

        Map<String, List<String>> missing = new TreeMap<>(withoutAction);
        missing.keySet().removeAll(WITHOUT_ACTION);
        assertThat(missing)
                .as("requests without x-acs-action; map them in DLFOpenApiActions")
                .isEmpty();
        assertThat(withoutAction.keySet())
                .as("WITHOUT_ACTION entries that now resolve; remove them")
                .containsAll(WITHOUT_ACTION);
    }

    /** Adding or removing a REST call fails here until docs/static/rest-*-open-api.yaml follows. */
    @Test
    void testRequestsMatchTheOpenApiSpec() throws Exception {
        Set<String> spec = OpenApiSpec.operations();
        Set<String> unsent = new TreeSet<>(spec);
        Map<String, List<String>> unspecified = new TreeMap<>();
        sendEveryRequest()
                .forEach(
                        (name, sent) -> {
                            for (String[] request : sent) {
                                String operation = OpenApiSpec.match(spec, request[0], request[1]);
                                if (operation == null) {
                                    unspecified
                                            .computeIfAbsent(name, k -> new ArrayList<>())
                                            .add(request[0] + " " + request[1]);
                                } else {
                                    unsent.remove(operation);
                                }
                            }
                        });

        assertThat(unspecified).as("requests the OpenAPI spec lacks; add them to it").isEmpty();
        assertThat(unsent)
                .as("spec operations RESTApi never sends; drop them or add the call")
                .isEmpty();
    }

    @Test
    void testResourceResponseContracts() throws Exception {
        JsonNode spec = OpenApiSpec.catalogSpec();
        JsonNode paths = spec.path("paths");
        String resources = "/v1/{prefix}/databases/{database}/resources";
        String resource = resources + "/{resource}";
        String versions = resource + "/versions";
        String missingDatabase = "FileResourceDatabaseNotExistErrorResponse";
        String missingResource = "DatabaseOrResourceNotExistErrorResponse";
        String missingVersion = "ResourceVersionNotExistErrorResponse";
        String conflict = "FileResourceConflictErrorResponse";
        JsonNode create = paths.path(resources).path("post");
        JsonNode publish = paths.path(versions).path("post");
        assertResourceResponses(create, "GetResourceResponse", missingDatabase);
        assertResourceResponses(
                paths.path(resource).path("get"), "GetResourceResponse", missingResource);
        assertResourceResponses(publish, "GetResourceVersionResponse", missingResource);
        for (String suffix : Arrays.asList("/latest", "/{version}")) {
            assertResourceResponses(
                    paths.path(versions + suffix).path("get"),
                    "GetResourceVersionResponse",
                    missingVersion);
        }
        assertThat(create.at("/responses/409/$ref").asText())
                .isEqualTo("#/components/responses/" + conflict);
        assertThat(errorType(spec, missingDatabase, 404).path("const").asText())
                .isEqualTo("DATABASE");
        assertThat(strings(errorType(spec, missingResource, 404).path("enum")))
                .containsExactlyInAnyOrder("DATABASE", "RESOURCE");
        assertThat(strings(errorType(spec, missingVersion, 404).path("enum")))
                .containsExactlyInAnyOrder("DATABASE", "RESOURCE", "RESOURCE_VERSION");
        JsonNode conflictType = errorType(spec, conflict, 409);
        assertThat(conflictType.path("type").asText()).isEqualTo("string");
        assertThat(conflictType.has("enum") || conflictType.has("const")).isFalse();
        assertThat(ErrorResponse.RESOURCE_TYPE_RESOURCE).isEqualTo("RESOURCE");
        assertThat(ErrorResponse.RESOURCE_TYPE_RESOURCE_VERSION).isEqualTo("RESOURCE_VERSION");
        assertThat(
                        strings(
                                spec.at(
                                        "/components/schemas/ErrorResponse/properties/resourceType/enum")))
                .contains("DATABASE", "TABLE", "RESOURCE", "RESOURCE_VERSION");
        assertThat(create.at("/requestBody/required").asBoolean()).isTrue();
        assertThat(publish.at("/requestBody/required").asBoolean()).isTrue();
        assertThat(create.at("/requestBody/content/application~1json/schema/$ref").asText())
                .isEqualTo("#/components/schemas/CreateResourceRequest");
        assertThat(publish.at("/requestBody/content/application~1json/schema/$ref").asText())
                .isEqualTo("#/components/schemas/CreateResourceVersionRequest");
        JsonNode parameters = paths.path(versions + "/{version}").at("/get/parameters");
        List<String> versionRefs = new ArrayList<>();
        for (JsonNode parameter : parameters) {
            if ("version".equals(parameter.path("name").asText())) {
                assertThat(parameter.path("required").asBoolean()).isTrue();
                versionRefs.add(parameter.at("/schema/$ref").asText());
            }
        }
        assertThat(versionRefs).containsExactly("#/components/schemas/ResourceVersionNumber");
    }

    private static void assertResourceResponses(
            JsonNode operation, String success, String missing) {
        JsonNode responses = operation.path("responses");
        assertThat(responses.at("/200/content/application~1json/schema/$ref").asText())
                .isEqualTo("#/components/schemas/" + success);
        assertThat(responses.at("/404/$ref").asText())
                .isEqualTo("#/components/responses/" + missing);
    }

    private static JsonNode errorType(JsonNode spec, String name, int status) {
        JsonNode constraints =
                spec.at(
                        "/components/responses/"
                                + name
                                + "/content/application~1json/schema/allOf");
        JsonNode rule = allOfInline(constraints, "#/components/schemas/ErrorResponse");
        assertThat(strings(rule.path("required"))).contains("resourceType");
        assertThat(rule.at("/properties/code/const").numberValue()).isEqualTo(status);
        return rule.at("/properties/resourceType");
    }

    private static JsonNode allOfInline(JsonNode allOf, String... expectedRefs) {
        assertThat(allOf.isArray()).isTrue();
        List<String> refs = new ArrayList<>();
        List<JsonNode> inline = new ArrayList<>();
        for (JsonNode member : allOf) {
            if (member.has("$ref")) {
                // Allow descriptions beside references, but keep constraints on the inline schema.
                assertThat(member.fieldNames()).toIterable().isSubsetOf("$ref", "description");
                refs.add(member.path("$ref").textValue());
            } else {
                inline.add(member);
            }
        }
        assertThat(refs).containsExactlyInAnyOrder(expectedRefs);
        assertThat(inline).hasSize(1);
        return inline.get(0);
    }

    private static List<String> strings(JsonNode array) {
        List<String> values = new ArrayList<>();
        array.forEach(node -> values.add(node.asText()));
        return values;
    }

    @Test
    void testResourceSchemaBoundaries() throws Exception {
        JsonNode spec = OpenApiSpec.catalogSpec();
        JsonNode schemas = spec.at("/components/schemas");
        JsonNode version = schemas.path("ResourceVersionNumber");
        assertThat(version.path("type").asText()).isEqualTo("integer");
        assertThat(version.path("format").asText()).isEqualTo("int32");
        assertThat(version.path("minimum").numberValue()).isEqualTo(0);
        assertThat(version.path("maximum").numberValue()).isEqualTo(Integer.MAX_VALUE);
        assertThat(strings(schemas.at("/CreateResourceRequest/required")))
                .containsExactlyInAnyOrder("name", "resourceType");
        assertThat(strings(schemas.at("/ResourceMetadata/required")))
                .containsExactlyInAnyOrder("identifier", "resourceType");
        JsonNode logical = schemas.path("GetResourceResponse");
        assertThat(logical.path("$ref").asText())
                .isEqualTo("#/components/schemas/ResourceMetadata");
        assertThat(logical.has("not")).isFalse();
        assertThat(strings(logical.path("required"))).isEmpty();
        for (String field : Arrays.asList("version", "alias", "uri", "size", "lastModifiedTime")) {
            assertThat(logical.at("/properties/" + field + "/type").textValue())
                    .as(field)
                    .isEqualTo("null");
        }
        JsonNode snapshot =
                allOfInline(
                        schemas.at("/GetResourceVersionResponse/allOf"),
                        "#/components/schemas/ResourceMetadata",
                        "#/components/schemas/ResourceFileSpec");
        assertThat(snapshot.at("/properties/version/$ref").textValue())
                .isEqualTo("#/components/schemas/ResourceVersionNumber");
        assertThat(strings(snapshot.path("required"))).contains("version");
        assertThat(schemas.at("/CreateResourceRequest/additionalProperties").asBoolean(true))
                .isFalse();
        assertThat(
                        schemas.at("/CreateResourceVersionRequest/unevaluatedProperties")
                                .asBoolean(true))
                .isFalse();
        assertThat(schemas.at("/CreateResourceVersionRequest/$ref").asText())
                .isEqualTo("#/components/schemas/ResourceFileSpec");
        assertThat(strings(schemas.at("/ResourceFileSpec/required")))
                .containsExactlyInAnyOrder("uri", "size", "lastModifiedTime");
        JsonNode identifier =
                allOfInline(
                        schemas.at("/ResourceMetadata/properties/identifier/allOf"),
                        "#/components/schemas/Identifier");
        assertThat(strings(identifier.path("required")))
                .containsExactlyInAnyOrder("database", "object");
        for (String field : Arrays.asList("database", "object")) {
            assertThat(identifier.at("/properties/" + field + "/$ref").textValue())
                    .isEqualTo("#/components/schemas/ResourcePathSegment");
        }
        assertThat(spec.at("/components/parameters/ResourcePrefix/schema/minLength").asInt())
                .isOne();
        assertThat(strings(spec.at("/components/parameters/ResourcePrefix/schema/not/enum")))
                .containsExactlyInAnyOrder(".", "..");
        Pattern pattern = Pattern.compile(schemas.at("/ResourcePathSegment/pattern").asText());
        for (String invalid : Arrays.asList("", ".", "..", " ", "\t", "\u001C", "\u2003")) {
            assertThat(pattern.matcher(invalid).find()).isFalse();
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ResourcePaths.checkResourcePathSegment(invalid));
        }
        for (String valid : Arrays.asList("\u00A0", " a b ", "?", ".\n", "\uD83D\uDE00")) {
            assertThat(pattern.matcher(valid).find()).isTrue();
            ResourcePaths.checkResourcePathSegment(valid);
        }
    }

    @Test
    void testModelNotFoundContract() throws Exception {
        JsonNode spec = OpenApiSpec.catalogSpec();
        String responseName = "DatabaseOrModelNotExistErrorResponse";
        JsonNode path = spec.path("paths").path("/v1/{prefix}/databases/{database}/models/{model}");
        for (String method : Arrays.asList("get", "delete")) {
            assertThat(path.path(method).path("responses").path("404").path("$ref").asText())
                    .isEqualTo("#/components/responses/" + responseName);
        }

        JsonNode responseSchema =
                spec.path("components")
                        .path("responses")
                        .path(responseName)
                        .path("content")
                        .path("application/json")
                        .path("schema");
        assertThat(responseSchema.path("allOf").get(0).path("$ref").asText())
                .isEqualTo("#/components/schemas/ErrorResponse");
        JsonNode discriminator = responseSchema.path("allOf").get(1);
        assertThat(discriminator.path("required").get(0).asText()).isEqualTo("resourceType");
        assertThat(
                        Arrays.asList(
                                discriminator
                                        .path("properties")
                                        .path("resourceType")
                                        .path("enum")
                                        .get(0)
                                        .asText(),
                                discriminator
                                        .path("properties")
                                        .path("resourceType")
                                        .path("enum")
                                        .get(1)
                                        .asText()))
                .containsExactlyInAnyOrder(
                        ErrorResponse.RESOURCE_TYPE_DATABASE, ErrorResponse.RESOURCE_TYPE_MODEL);

        List<String> errorResourceTypes = new ArrayList<>();
        spec.path("components")
                .path("schemas")
                .path("ErrorResponse")
                .path("properties")
                .path("resourceType")
                .path("enum")
                .forEach(value -> errorResourceTypes.add(value.asText()));
        assertThat(errorResourceTypes).contains(ErrorResponse.RESOURCE_TYPE_MODEL);
    }

    @Test
    void testModelPathSegmentContract() throws Exception {
        JsonNode spec = OpenApiSpec.catalogSpec();
        String pathSegmentRef = "#/components/schemas/ModelPathSegment";
        for (String path :
                Arrays.asList(
                        "/v1/{prefix}/databases/{database}/models",
                        "/v1/{prefix}/databases/{database}/models/{model}")) {
            JsonNode pathItem = spec.path("paths").path(path);
            for (String method : Arrays.asList("get", pathItem.has("post") ? "post" : "delete")) {
                for (JsonNode parameter : pathItem.path(method).path("parameters")) {
                    if ("database".equals(parameter.path("name").asText())
                            || "model".equals(parameter.path("name").asText())) {
                        assertThat(parameter.path("schema").path("$ref").asText())
                                .isEqualTo(pathSegmentRef);
                    }
                }
            }
        }
        JsonNode modelPathSegment =
                spec.path("components").path("schemas").path("ModelPathSegment");
        assertThat(modelPathSegment.path("minLength").asInt()).isEqualTo(1);
        assertThat(modelPathSegment.path("pattern").asText()).isEqualTo("^(?!\\.{1,2}$).+");
    }

    /** Requests sent by each public method, by name; "RESTApi" holds the constructor's. */
    private Map<String, List<String[]>> sendEveryRequest() throws Exception {
        Map<String, List<String[]>> sent = new TreeMap<>();
        Options withConfig = new Options(options.toMap());
        withConfig.set(WAREHOUSE, "x1");
        try {
            new RESTApi(withConfig, true);
        } catch (RuntimeException ignored) {
            // a reply of {} may not parse; only the request matters
        }
        sent.put("RESTApi", new ArrayList<>(requests));
        List<String> silent = new ArrayList<>();
        if (requests.isEmpty()) {
            silent.add("RESTApi(Options, boolean)");
        }

        RESTApi api = new RESTApi(options, false);
        for (Method method : RESTApi.class.getDeclaredMethods()) {
            if (!Modifier.isPublic(method.getModifiers())
                    || Modifier.isStatic(method.getModifiers())
                    || method.getName().equals("options")) {
                continue;
            }
            requests.clear();
            try {
                method.invoke(api, arguments(method));
            } catch (InvocationTargetException ignored) {
                // a reply of {} may not parse; only the request matters
            }
            if (requests.isEmpty()) {
                silent.add(method.toGenericString());
            }
            sent.computeIfAbsent(method.getName(), k -> new ArrayList<>()).addAll(requests);
        }
        assertThat(silent).as("methods that sent no request; give them arguments").isEmpty();
        return sent;
    }

    private static Object[] arguments(Method method) {
        Parameter[] parameters = method.getParameters();
        Object[] arguments = new Object[parameters.length];
        for (int i = 0; i < parameters.length; i++) {
            Class<?> type = parameters[i].getType();
            if (parameters[i].isAnnotationPresent(Nullable.class)) {
                arguments[i] = null;
            } else if (type.isEnum()) {
                arguments[i] = type.getEnumConstants()[0];
            } else {
                arguments[i] = ARGUMENTS.get(type);
            }
        }
        return arguments;
    }

    private static Map<Class<?>, Object> arguments() {
        PermissionResource table =
                new PermissionResource(ResourceType.TABLE, "db", "t", null, null);
        Map<Class<?>, Object> arguments = new HashMap<>();
        arguments.put(String.class, "SELECT");
        arguments.put(Integer.class, 1);
        arguments.put(int.class, 1);
        arguments.put(Long.class, 1L);
        arguments.put(long.class, 1L);
        arguments.put(boolean.class, false);
        arguments.put(Instant.class, Instant.EPOCH);
        arguments.put(List.class, Collections.emptyList());
        arguments.put(Map.class, Collections.emptyMap());
        arguments.put(Identifier.class, Identifier.create("db", "t"));
        arguments.put(
                Resource.class,
                new Resource(
                        Identifier.create("db", "t"),
                        org.apache.paimon.resource.ResourceType.JAR,
                        null));
        arguments.put(ResourceFileSpec.class, new ResourceFileSpec("t.jar", -1, -1));
        arguments.put(Schema.class, Schema.newBuilder().column("id", DataTypes.INT()).build());
        arguments.put(
                CreateModelRequest.class,
                new CreateModelRequest(
                        "t",
                        null,
                        new ProviderModelDefinition(
                                "provider",
                                "model",
                                Collections.singletonList(new ModelField("input", "STRING", null)),
                                null,
                                Collections.emptyMap())));
        arguments.put(
                Function.class, new FunctionImpl(Identifier.create("db", "f"), new HashMap<>()));
        arguments.put(SemanticViewDefinition.class, new SemanticViewDefinition("x1", "x1"));
        arguments.put(PermissionResource.class, table);
        arguments.put(
                PermissionAssignment.class, new PermissionAssignment(table, "SELECT", "x1", null));
        arguments.put(
                ListPermissionsRequest.class,
                new ListPermissionsRequest(
                        ResourceType.TABLE, "db", "t", null, null, null, null, null, null));
        arguments.put(
                ListPoliciesRequest.class,
                new ListPoliciesRequest(table, null, null, null, null, null));
        arguments.put(DataPolicy.class, DataPolicy.rowFilter(table, new RowFilter("x1"), "x1"));
        return arguments;
    }
}
