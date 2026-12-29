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

import org.apache.paimon.annotation.Experimental;
import org.apache.paimon.management.PermissionResource;
import org.apache.paimon.options.Options;

import org.apache.paimon.shade.guava30.com.google.common.base.Joiner;

import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

import static org.apache.paimon.rest.RESTUtil.encodeString;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Resource paths for REST catalog. */
public class ResourcePaths {

    protected static final String V1 = "/v1";
    protected static final String DATABASES = "databases";
    protected static final String TABLES = "tables";
    protected static final String PARTITIONS = "partitions";
    protected static final String BRANCHES = "branches";
    protected static final String TAGS = "tags";
    protected static final String SNAPSHOTS = "snapshots";
    protected static final String CONSUMERS = "consumers";
    protected static final String SCHEMAS = "schemas";
    protected static final String VIEWS = "views";
    protected static final String SEMANTIC_VIEWS = "semantic-views";
    protected static final String TABLE_DETAILS = "table-details";
    protected static final String VIEW_DETAILS = "view-details";
    protected static final String ROLLBACK = "rollback";
    protected static final String REGISTER = "register";
    protected static final String FUNCTIONS = "functions";
    protected static final String MODELS = "models";
    protected static final String RESOURCES = "resources";
    protected static final String VERSIONS = "versions";
    protected static final String FUNCTION_DETAILS = "function-details";
    protected static final String PERMISSIONS = "permissions";
    protected static final String POLICIES = "policies";
    protected static final String LABELS = "labels";
    protected static final String ID = "id";

    private static final Joiner SLASH = Joiner.on("/").skipNulls();

    // Keep this set in sync with ResourcePathSegment. Regex whitespace differs across runtimes.
    private static final Pattern BLANK_RESOURCE_NAME =
            Pattern.compile(
                    "[\\u0009-\\u000D\\u001C-\\u0020\\u1680\\u2000-\\u2006\\u2008-\\u200A\\u2028\\u2029\\u205F\\u3000]*");

    public static String config() {
        return String.format("%s/config", V1);
    }

    public static ResourcePaths forCatalogProperties(Options options) {
        return new ResourcePaths(options.get(RESTCatalogInternalOptions.PREFIX));
    }

    private final String prefix;
    private final boolean validResourcePrefix;

    public ResourcePaths(String prefix) {
        this.prefix = encodeString(prefix);
        // URLEncoder replaces unpaired surrogates with '?', so check the original prefix.
        this.validResourcePrefix =
                !prefix.isEmpty() && StandardCharsets.UTF_8.newEncoder().canEncode(prefix);
    }

    /** Label listing; the entity is named in the query, never in the path. */
    @Experimental
    public String labels() {
        return SLASH.join(V1, prefix, LABELS);
    }

    /** Single-binding label actions name the entity and key in the request body. */
    @Experimental
    public String getLabel() {
        return SLASH.join(labels(), "get");
    }

    @Experimental
    public String upsertLabel() {
        return SLASH.join(labels(), "upsert");
    }

    @Experimental
    public String deleteLabel() {
        return SLASH.join(labels(), "delete");
    }

    private static String encodePathSegment(String value) {
        // Form encoding leaves dot segments unchanged, but they must be treated as names here.
        if (".".equals(value) || "..".equals(value)) {
            return value.replace(".", "%2E");
        }
        return encodeString(value);
    }

    /** Semantic view names are encoded as independent path segments. */
    @Experimental
    public String semanticViews(String database) {
        checkArgument(database != null && !database.trim().isEmpty(), "database must not be blank");
        return SLASH.join(V1, prefix, DATABASES, encodePathSegment(database), SEMANTIC_VIEWS);
    }

    @Experimental
    public String semanticView(String database, String semanticView) {
        checkArgument(
                semanticView != null && !semanticView.trim().isEmpty(),
                "semanticView must not be blank");
        return SLASH.join(semanticViews(database), encodePathSegment(semanticView));
    }

    @Experimental
    public String permissions() {
        return SLASH.join(V1, prefix, PERMISSIONS);
    }

    @Experimental
    public String grantPermission() {
        return SLASH.join(permissions(), "grant");
    }

    @Experimental
    public String revokePermission() {
        return SLASH.join(permissions(), "revoke");
    }

    /** Policy collection nested below its attachment resource. */
    @Experimental
    public String policies(PermissionResource resource) {
        resource.validatePolicyAttachment();
        return SLASH.join(table(resource.getDatabase(), resource.getTable()), POLICIES);
    }

    /** Action endpoint for dropping one policy from its attachment resource. */
    @Experimental
    public String dropPolicy(PermissionResource resource) {
        return SLASH.join(policies(resource), "drop");
    }

    public String databases() {
        return SLASH.join(V1, prefix, DATABASES);
    }

    public String database(String databaseName) {
        return SLASH.join(V1, prefix, DATABASES, encodeString(databaseName));
    }

    public String models(String databaseName) {
        checkModelPathSegment(databaseName, "databaseName");
        return SLASH.join(V1, prefix, DATABASES, encodeString(databaseName), MODELS);
    }

    public String model(String databaseName, String modelName) {
        checkModelPathSegment(modelName, "modelName");
        return SLASH.join(models(databaseName), encodeString(modelName));
    }

    private static void checkModelPathSegment(String value, String name) {
        checkArgument(value != null && !value.trim().isEmpty(), "%s must not be blank", name);
        checkArgument(
                !".".equals(value) && !"..".equals(value), "%s must not be a dot segment", name);
    }

    @Experimental
    public String resources(String databaseName) {
        checkArgument(
                validResourcePrefix, "Resource prefix must be non-empty and encodable as UTF-8.");
        checkArgument(
                !".".equals(prefix) && !"..".equals(prefix),
                "Resource prefix must not be '.' or '..'.");
        checkResourcePathSegment(databaseName);
        return SLASH.join(database(databaseName), RESOURCES);
    }

    @Experimental
    public String resource(String databaseName, String resourceName) {
        checkResourcePathSegment(resourceName);
        return SLASH.join(resources(databaseName), encodeString(resourceName));
    }

    @Experimental
    public String resourceVersions(String databaseName, String resourceName) {
        return SLASH.join(resource(databaseName, resourceName), VERSIONS);
    }

    @Experimental
    public String latestResourceVersion(String databaseName, String resourceName) {
        return SLASH.join(resourceVersions(databaseName, resourceName), "latest");
    }

    @Experimental
    public String resourceVersion(String databaseName, String resourceName, int version) {
        checkArgument(version >= 0, "Resource version must be non-negative.");
        return SLASH.join(resourceVersions(databaseName, resourceName), version);
    }

    /** The same name restrictions apply to path segments and names in resource metadata. */
    @Experimental
    public static void checkResourcePathSegment(String value) {
        checkArgument(
                value != null && !BLANK_RESOURCE_NAME.matcher(value).matches(),
                "Resource path segment must not be blank.");
        checkArgument(
                StandardCharsets.UTF_8.newEncoder().canEncode(value),
                "Resource path segment must be encodable as UTF-8.");
        checkArgument(
                !".".equals(value) && !"..".equals(value),
                "Resource path segment must not be '.' or '..'.");
    }

    public String tables(String databaseName) {
        return SLASH.join(V1, prefix, DATABASES, encodeString(databaseName), TABLES);
    }

    public String tableDetails(String databaseName) {
        return SLASH.join(V1, prefix, DATABASES, encodeString(databaseName), TABLE_DETAILS);
    }

    public String tables() {
        return SLASH.join(V1, prefix, TABLES);
    }

    public String table(String tableId) {
        return SLASH.join(V1, prefix, TABLES, ID, encodeString(tableId));
    }

    public String table(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName));
    }

    public String renameTable() {
        return SLASH.join(V1, prefix, TABLES, "rename");
    }

    public String replaceTable(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                "replace");
    }

    public String commitTable(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                "commit");
    }

    public String commitLock(String databaseName, String objectName) {
        return table(databaseName, objectName) + "/commit-lock";
    }

    public String rollbackTable(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                ROLLBACK);
    }

    public String rollbackSchemaTable(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                "rollback-schema");
    }

    public String registerTable(String databaseName) {
        return SLASH.join(V1, prefix, DATABASES, encodeString(databaseName), REGISTER);
    }

    public String tableToken(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                "token");
    }

    public String tableSnapshot(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                "snapshot");
    }

    public String tableSnapshot(String databaseName, String objectName, String version) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                SNAPSHOTS,
                version);
    }

    public String snapshots(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                SNAPSHOTS);
    }

    public String schemas(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                SCHEMAS);
    }

    public String schemas(String databaseName, String objectName, String version) {
        return SLASH.join(schemas(databaseName, objectName), encodeString(version));
    }

    public String authTable(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                "auth");
    }

    public String partitions(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                PARTITIONS);
    }

    public String dropPartitions(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                PARTITIONS,
                "drop");
    }

    public String markDonePartitions(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                PARTITIONS,
                "mark");
    }

    public String listPartitionsByNames(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                PARTITIONS,
                "list-by-names");
    }

    public String listPartitionsByFilter(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                PARTITIONS,
                "list-by-filter");
    }

    public String branches(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                BRANCHES);
    }

    public String branch(String databaseName, String objectName, String branchName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                BRANCHES,
                encodeString(branchName));
    }

    public String forwardBranch(String databaseName, String tableName, String branch) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(tableName),
                BRANCHES,
                encodeString(branch),
                "forward");
    }

    public String tags(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                TAGS);
    }

    public String consumers(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                CONSUMERS);
    }

    public String resetConsumer(String databaseName, String objectName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                CONSUMERS,
                "reset");
    }

    public String tag(String databaseName, String objectName, String tagName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                TABLES,
                encodeString(objectName),
                TAGS,
                encodeString(tagName));
    }

    public String views(String databaseName) {
        return SLASH.join(V1, prefix, DATABASES, encodeString(databaseName), VIEWS);
    }

    public String viewDetails(String databaseName) {
        return SLASH.join(V1, prefix, DATABASES, encodeString(databaseName), VIEW_DETAILS);
    }

    public String views() {
        return SLASH.join(V1, prefix, VIEWS);
    }

    public String view(String databaseName, String viewName) {
        return SLASH.join(
                V1, prefix, DATABASES, encodeString(databaseName), VIEWS, encodeString(viewName));
    }

    public String renameView() {
        return SLASH.join(V1, prefix, VIEWS, "rename");
    }

    public String functions(String databaseName) {
        return SLASH.join(V1, prefix, DATABASES, encodeString(databaseName), FUNCTIONS);
    }

    public String functions() {
        return SLASH.join(V1, prefix, FUNCTIONS);
    }

    public String functionDetails(String databaseName) {
        return SLASH.join(V1, prefix, DATABASES, encodeString(databaseName), FUNCTION_DETAILS);
    }

    public String function(String databaseName, String functionName) {
        return SLASH.join(
                V1,
                prefix,
                DATABASES,
                encodeString(databaseName),
                FUNCTIONS,
                encodeString(functionName));
    }
}
