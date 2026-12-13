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

import org.apache.paimon.PagedList;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.resource.ResourceChange;
import org.apache.paimon.resource.ResourceFileNotAvailableException;
import org.apache.paimon.resource.ResourceFileSpec;
import org.apache.paimon.resource.ResourceType;
import org.apache.paimon.rest.auth.RESTAuthParameter;
import org.apache.paimon.rest.requests.AlterResourceRequest;
import org.apache.paimon.rest.requests.CreateResourceRequest;
import org.apache.paimon.rest.requests.CreateResourceVersionRequest;
import org.apache.paimon.rest.requests.SetResourceVersionAliasRequest;
import org.apache.paimon.rest.requests.UpdateResourceVersionRequest;
import org.apache.paimon.rest.responses.ErrorResponse;
import org.apache.paimon.rest.responses.GetResourceResponse;
import org.apache.paimon.rest.responses.GetResourceVersionResponse;
import org.apache.paimon.rest.responses.ListResourceDetailsResponse;
import org.apache.paimon.rest.responses.ListResourceVersionsResponse;
import org.apache.paimon.rest.responses.ListResourcesGloballyResponse;
import org.apache.paimon.rest.responses.ListResourcesResponse;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import okhttp3.mockwebserver.MockResponse;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.apache.paimon.rest.RESTApi.DATABASE_NAME_PATTERN;
import static org.apache.paimon.rest.RESTApi.PAGE_TOKEN;
import static org.apache.paimon.rest.RESTApi.RESOURCE_NAME_PATTERN;
import static org.apache.paimon.rest.RESTCatalogServer.getMaxResults;

/** Stateful file resource and version endpoints used by {@link RESTCatalogServer}. */
final class RESTCatalogResourceHandler {
    private final RESTCatalogServer server;
    private final Set<String> databaseNames;
    private final Set<String> tableNames;
    private final Map<String, CreateResourceRequest> resourceStore = new HashMap<>();
    private final Map<String, NavigableMap<Integer, GetResourceVersionResponse>> resourceVersions =
            new HashMap<>();

    RESTCatalogResourceHandler(
            RESTCatalogServer server, Set<String> databaseNames, Set<String> tableNames) {
        this.server = server;
        this.databaseNames = databaseNames;
        this.tableNames = tableNames;
    }

    static boolean matches(String[] paths) {
        return paths.length >= 2
                && (ResourcePaths.RESOURCES.equals(paths[1])
                        || ResourcePaths.RESOURCE_DETAILS.equals(paths[1]));
    }

    synchronized boolean exists(Identifier identifier) {
        return resourceStore.containsKey(identifier.getFullName());
    }

    synchronized void removeDatabase(String databaseName) {
        resourceStore
                .keySet()
                .removeIf(key -> Identifier.fromString(key).getDatabaseName().equals(databaseName));
        resourceVersions
                .keySet()
                .removeIf(key -> Identifier.fromString(key).getDatabaseName().equals(databaseName));
    }

    MockResponse conflict(Identifier identifier) {
        return error(
                ErrorResponse.RESOURCE_TYPE_RESOURCE,
                identifier.getObjectName(),
                new Catalog.ResourceAlreadyExistException(identifier),
                409);
    }

    synchronized MockResponse handle(
            String databaseName,
            String[] paths,
            RESTAuthParameter request,
            Map<String, String> parameters)
            throws Exception {
        if (!databaseNames.contains(databaseName)) {
            throw new Catalog.DatabaseNotExistException(databaseName);
        }
        try {
            if (ResourcePaths.RESOURCE_DETAILS.equals(paths[1])) {
                return resourceDetailsHandle(databaseName, parameters);
            }
            if (paths.length == 2) {
                return resourcesApiHandler(
                        databaseName, request.method(), request.data(), parameters);
            }
            Identifier id = Identifier.create(databaseName, RESTUtil.decodeString(paths[2]));
            if (paths.length == 3) {
                return resourceApiHandler(id, request.method(), request.data());
            }
            if ("versions".equals(paths[3]) || "aliases".equals(paths[3])) {
                return resourceVersionsHandle(
                        id, request.method(), request.data(), paths, parameters);
            }
            return new MockResponse().setResponseCode(404);
        } catch (Catalog.ResourceVersionNotExistException e) {
            return error(ErrorResponse.RESOURCE_TYPE_RESOURCE_VERSION, e.versionOrAlias(), e, 404);
        } catch (Catalog.ResourceVersionAlreadyExistException e) {
            return error(ErrorResponse.RESOURCE_TYPE_RESOURCE_VERSION, e.alias(), e, 409);
        } catch (ResourceFileNotAvailableException e) {
            return error(ErrorResponse.RESOURCE_TYPE_RESOURCE_FILE, null, e, 404);
        } catch (Catalog.ResourceNotExistException e) {
            return error(
                    ErrorResponse.RESOURCE_TYPE_RESOURCE, e.identifier().getObjectName(), e, 404);
        }
    }

    private MockResponse error(String type, String name, Exception e, int status) {
        return server.mockResponse(new ErrorResponse(type, name, e.getMessage(), status), status);
    }

    private MockResponse resourcesApiHandler(
            String databaseName, String method, String data, Map<String, String> parameters)
            throws Exception {
        switch (method) {
            case "GET":
                String resourceNamePattern = parameters.get(RESOURCE_NAME_PATTERN);
                List<String> resourceNames =
                        resourceStore.keySet().stream()
                                .map(Identifier::fromString)
                                .filter(
                                        id ->
                                                id.getDatabaseName().equals(databaseName)
                                                        && (Objects.isNull(resourceNamePattern)
                                                                || server.matchNamePattern(
                                                                        id.getObjectName(),
                                                                        resourceNamePattern)))
                                .map(Identifier::getObjectName)
                                .collect(Collectors.toList());
                return generateFinalListResourcesResponse(parameters, resourceNames);
            case "POST":
                CreateResourceRequest createRequest =
                        parseResourceRequest(data, CreateResourceRequest.class);
                Identifier resourceId = Identifier.create(databaseName, createRequest.name());
                if (resourceStore.containsKey(resourceId.getFullName())) {
                    return conflict(resourceId);
                }
                if (tableNames.contains(resourceId.getFullName())) {
                    throw new Catalog.TableAlreadyExistException(resourceId);
                }
                ResourceType.fromValue(createRequest.resourceType())
                        .validateName(resourceId.getObjectName());
                resourceStore.put(resourceId.getFullName(), createRequest);
                resourceVersions.put(resourceId.getFullName(), new TreeMap<>());
                return new MockResponse().setResponseCode(200);
            default:
                return new MockResponse().setResponseCode(404);
        }
    }

    private MockResponse resourceApiHandler(Identifier identifier, String method, String data)
            throws Exception {
        String key = identifier.getFullName();
        if (!resourceStore.containsKey(key)) {
            throw new Catalog.ResourceNotExistException(identifier);
        }
        switch (method) {
            case "GET":
                return server.mockResponse(latestResourceVersion(identifier), 200);
            case "DELETE":
                resourceStore.remove(key);
                resourceVersions.remove(key);
                return new MockResponse().setResponseCode(200);
            case "POST":
                AlterResourceRequest request =
                        parseResourceRequest(data, AlterResourceRequest.class);
                CreateResourceRequest logical = resourceStore.get(key);
                String comment = logical.comment();
                GetResourceVersionResponse target = null;
                String uri = null;
                for (ResourceChange change : request.changes()) {
                    if (change instanceof ResourceChange.UpdateResourceComment) {
                        comment = ((ResourceChange.UpdateResourceComment) change).comment();
                    } else if (change instanceof ResourceChange.UpdateResourceUri) {
                        target = latestResourceVersion(identifier);
                        uri = ((ResourceChange.UpdateResourceUri) change).uri();
                        new ResourceFileSpec(uri, target.size(), target.lastModifiedTime());
                    }
                }
                // Validate every change before changing any metadata.
                resourceStore.put(
                        key,
                        new CreateResourceRequest(logical.name(), comment, logical.resourceType()));
                NavigableMap<Integer, GetResourceVersionResponse> versions =
                        resourceVersions.get(key);
                for (Map.Entry<Integer, GetResourceVersionResponse> entry : versions.entrySet()) {
                    GetResourceVersionResponse previous = entry.getValue();
                    ResourceFileSpec file =
                            new ResourceFileSpec(
                                    target != null && target.version() == previous.version()
                                            ? uri
                                            : previous.uri(),
                                    previous.size(),
                                    previous.lastModifiedTime());
                    entry.setValue(
                            versionResponse(
                                    identifier, previous.version(), previous.alias(), file));
                }
                return new MockResponse().setResponseCode(200);
            default:
                return new MockResponse().setResponseCode(405);
        }
    }

    private int allocateResourceVersion(Identifier identifier) {
        // Test fixture only; the production service owns allocation and number reuse.
        NavigableMap<Integer, GetResourceVersionResponse> versions =
                resourceVersions.get(identifier.getFullName());
        return versions == null || versions.isEmpty() ? 0 : versions.lastKey() + 1;
    }

    private GetResourceVersionResponse versionResponse(
            Identifier identifier, int version, String alias, ResourceFileSpec file) {
        CreateResourceRequest logical = resourceStore.get(identifier.getFullName());
        return new GetResourceVersionResponse(
                identifier.getObjectName(),
                logical.comment(),
                file.uri(),
                file.size(),
                file.lastModifiedTime(),
                logical.resourceType(),
                "owner",
                1L,
                "owner",
                1L,
                "owner",
                version,
                alias);
    }

    private GetResourceVersionResponse latestResourceVersion(Identifier identifier) {
        NavigableMap<Integer, GetResourceVersionResponse> versions =
                resourceVersions.get(identifier.getFullName());
        if (versions.isEmpty()) {
            throw new ResourceFileNotAvailableException(identifier);
        }
        return versions.lastEntry().getValue();
    }

    private MockResponse resourceVersionsHandle(
            Identifier identifier,
            String method,
            String data,
            String[] paths,
            Map<String, String> parameters)
            throws Exception {
        String key = identifier.getFullName();
        if (!resourceStore.containsKey(key)) {
            throw new Catalog.ResourceNotExistException(identifier);
        }
        NavigableMap<Integer, GetResourceVersionResponse> versions = resourceVersions.get(key);
        if (paths.length == 4) {
            if ("POST".equals(method)) {
                JsonNode body = RESTApi.OBJECT_MAPPER.readTree(data);
                if (body == null || !body.isObject()) {
                    throw new IllegalArgumentException("Resource version body must be an object");
                }
                JsonNode version = body.get("version");
                if (version != null
                        && !version.isNull()
                        && !(version.isIntegralNumber()
                                && version.canConvertToInt()
                                && version.intValue() == 0)) {
                    throw new IllegalArgumentException("Omit version or use legacy integer 0");
                }
                CreateResourceVersionRequest request =
                        parseResourceRequest(data, CreateResourceVersionRequest.class);
                for (GetResourceVersionResponse existing : versions.values()) {
                    if (request.alias() != null && request.alias().equals(existing.alias())) {
                        throw new Catalog.ResourceVersionAlreadyExistException(
                                identifier, request.alias());
                    }
                }
                int number = allocateResourceVersion(identifier);
                versions.put(
                        number,
                        versionResponse(
                                identifier,
                                number,
                                request.alias(),
                                new ResourceFileSpec(
                                        request.uri(),
                                        request.size(),
                                        request.lastModifiedTime())));
                return new MockResponse().setResponseCode(200);
            }
            if ("GET".equals(method)) {
                int maxResults = getMaxResults(parameters);
                String token = parameters.get(PAGE_TOKEN);
                int after = token == null ? -1 : Integer.parseInt(token);
                List<GetResourceVersionResponse> remaining =
                        versions.tailMap(after, false).values().stream()
                                .collect(Collectors.toList());
                List<GetResourceVersionResponse> page =
                        remaining.stream().limit(maxResults).collect(Collectors.toList());
                String next =
                        remaining.size() > page.size()
                                ? String.valueOf(page.get(page.size() - 1).version())
                                : null;
                return server.mockResponse(new ListResourceVersionsResponse(page, next), 200);
            }
        }
        if (paths.length == 5 && "aliases".equals(paths[3])) {
            String alias = RESTUtil.decodeString(paths[4]);
            for (GetResourceVersionResponse version : versions.values()) {
                if (alias.equals(version.alias())) {
                    if ("GET".equals(method)) {
                        return server.mockResponse(version, 200);
                    }
                    if ("DELETE".equals(method)) {
                        versions.put(
                                version.version(),
                                versionResponse(
                                        identifier,
                                        version.version(),
                                        null,
                                        new ResourceFileSpec(
                                                version.uri(),
                                                version.size(),
                                                version.lastModifiedTime())));
                        return new MockResponse().setResponseCode(200);
                    }
                    return new MockResponse().setResponseCode(405);
                }
            }
            throw new Catalog.ResourceVersionNotExistException(identifier, alias);
        }
        if (paths.length == 5
                || (paths.length == 6
                        && ("resource".equals(paths[5]) || "aliases".equals(paths[5])))) {
            int number = Integer.parseInt(paths[4]);
            GetResourceVersionResponse version = versions.get(number);
            if (version == null) {
                throw new Catalog.ResourceVersionNotExistException(
                        identifier, String.valueOf(number));
            }
            if (paths.length == 5 && "GET".equals(method)) {
                return server.mockResponse(version, 200);
            }
            if (paths.length == 5 && "DELETE".equals(method)) {
                versions.remove(number);
                return new MockResponse().setResponseCode(200);
            }
            if (paths.length == 6 && "aliases".equals(paths[5]) && "POST".equals(method)) {
                SetResourceVersionAliasRequest request =
                        parseResourceRequest(data, SetResourceVersionAliasRequest.class);
                for (GetResourceVersionResponse existing : versions.values()) {
                    if (existing.version() != number && request.alias().equals(existing.alias())) {
                        throw new Catalog.ResourceVersionAlreadyExistException(
                                identifier, request.alias());
                    }
                }
                versions.put(
                        number,
                        versionResponse(
                                identifier,
                                number,
                                request.alias(),
                                new ResourceFileSpec(
                                        version.uri(),
                                        version.size(),
                                        version.lastModifiedTime())));
                return new MockResponse().setResponseCode(200);
            }
            if (paths.length == 6 && "POST".equals(method)) {
                UpdateResourceVersionRequest request =
                        parseResourceRequest(data, UpdateResourceVersionRequest.class);
                GetResourceVersionResponse result =
                        versionResponse(
                                identifier,
                                number,
                                version.alias(),
                                new ResourceFileSpec(
                                        request.uri(), request.size(), request.lastModifiedTime()));
                versions.put(number, result);
                return server.mockResponse(result, 200);
            }
        }
        return new MockResponse().setResponseCode(405);
    }

    private static <T> T parseResourceRequest(String data, Class<T> clazz) {
        try {
            T request = RESTApi.fromJson(data, clazz);
            if (request == null) {
                throw new IllegalArgumentException("Resource request body must not be null");
            }
            return request;
        } catch (JsonProcessingException e) {
            Throwable cause = e.getCause();
            if (cause instanceof IllegalArgumentException) {
                throw (IllegalArgumentException) cause;
            }
            throw new IllegalArgumentException(e.getMessage(), e);
        }
    }

    private MockResponse resourceDetailsHandle(
            String databaseName, Map<String, String> parameters) {
        String resourceNamePattern = parameters.get(RESOURCE_NAME_PATTERN);
        List<GetResourceResponse> resourceDetails =
                resourceStore.entrySet().stream()
                        .filter(
                                e -> {
                                    Identifier id = Identifier.fromString(e.getKey());
                                    return id.getDatabaseName().equals(databaseName)
                                            && (Objects.isNull(resourceNamePattern)
                                                    || server.matchNamePattern(
                                                            id.getObjectName(),
                                                            resourceNamePattern));
                                })
                        .filter(e -> !resourceVersions.get(e.getKey()).isEmpty())
                        .map(
                                e ->
                                        (GetResourceResponse)
                                                latestResourceVersion(
                                                        Identifier.fromString(e.getKey())))
                        .collect(Collectors.toList());

        int maxResults;
        try {
            maxResults = getMaxResults(parameters);
        } catch (NumberFormatException e) {
            return server.handleInvalidMaxResults(parameters);
        }
        String pageToken = parameters.getOrDefault(PAGE_TOKEN, null);

        if (!resourceDetails.isEmpty()) {
            PagedList<GetResourceResponse> pagedResourceDetails =
                    server.buildPagedEntities(resourceDetails, maxResults, pageToken);
            return server.mockResponse(
                    new ListResourceDetailsResponse(
                            pagedResourceDetails.getElements(),
                            pagedResourceDetails.getNextPageToken()),
                    200);
        }
        return server.mockResponse(
                new ListResourceDetailsResponse(Collections.emptyList(), null), 200);
    }

    private MockResponse generateFinalListResourcesResponse(
            Map<String, String> parameters, List<String> resourceNames) {
        int maxResults;
        try {
            maxResults = getMaxResults(parameters);
        } catch (NumberFormatException e) {
            return server.handleInvalidMaxResults(parameters);
        }
        String pageToken = parameters.getOrDefault(PAGE_TOKEN, null);
        PagedList<String> pagedResources =
                server.buildPagedEntities(resourceNames, maxResults, pageToken);
        RESTResponse response =
                new ListResourcesResponse(
                        pagedResources.getElements(), pagedResources.getNextPageToken());
        return server.mockResponse(response, 200);
    }

    synchronized MockResponse listGlobally(Map<String, String> parameters) {
        RESTResponse response;
        List<Identifier> resources = listResources(parameters);
        if (!resources.isEmpty()) {
            int maxResults;
            try {
                maxResults = getMaxResults(parameters);
            } catch (NumberFormatException e) {
                return server.handleInvalidMaxResults(parameters);
            }
            String pageToken = parameters.get(PAGE_TOKEN);
            PagedList<Identifier> pagedResources =
                    server.buildPagedEntities(resources, maxResults, pageToken);
            response =
                    new ListResourcesGloballyResponse(
                            pagedResources.getElements(), pagedResources.getNextPageToken());
        } else {
            response = new ListResourcesGloballyResponse(Collections.emptyList(), null);
        }
        return server.mockResponse(response, 200);
    }

    private List<Identifier> listResources(Map<String, String> parameters) {
        String resourceNamePattern = parameters.get(RESOURCE_NAME_PATTERN);
        String databaseNamePattern = parameters.get(DATABASE_NAME_PATTERN);
        List<Identifier> fullResources = new ArrayList<>();
        for (Map.Entry<String, CreateResourceRequest> entry : resourceStore.entrySet()) {
            Identifier identifier = Identifier.fromString(entry.getKey());
            if ((Objects.isNull(databaseNamePattern)
                            || server.matchNamePattern(
                                    identifier.getDatabaseName(), databaseNamePattern))
                    && (Objects.isNull(resourceNamePattern)
                            || server.matchNamePattern(
                                    identifier.getObjectName(), resourceNamePattern))) {
                fullResources.add(identifier);
            }
        }
        return fullResources;
    }
}
