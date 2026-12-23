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
import org.apache.paimon.flink.action.cdc.mongodb.SchemaAcquisitionMode;
import org.apache.paimon.flink.sink.cdc.CdcSchema;
import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecord;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.PathNotFoundException;
import org.apache.flink.configuration.Configuration;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

import static org.apache.paimon.flink.action.cdc.mongodb.MongoDBActionUtils.DEFAULT_ID_GENERATION;
import static org.apache.paimon.flink.action.cdc.mongodb.MongoDBActionUtils.FIELD_NAME;
import static org.apache.paimon.flink.action.cdc.mongodb.MongoDBActionUtils.PARSER_PATH;
import static org.apache.paimon.flink.action.cdc.mongodb.MongoDBActionUtils.START_MODE;

/** Interface for processing strategies tailored for different MongoDB versions. */
public interface MongoVersionStrategy {

    String ID_FIELD = "_id";
    String OID_FIELD = "$oid";

    /**
     * A compiled JSONPath of property names, such as {@code $['a']['b']} or {@code $["a"]}. Names
     * with a dot or with their own quote are left out.
     */
    Pattern PROPERTY_PATH = Pattern.compile("\\$(\\['[^'.]+']|\\[\"[^\".]+\"])+");

    /**
     * Extracts records from the provided JsonNode.
     *
     * @param root The root JsonNode containing the MongoDB record.
     * @return A list of RichCdcMultiplexRecord extracted from the root node.
     * @throws JsonProcessingException If there's an error during JSON processing.
     */
    List<RichCdcMultiplexRecord> extractRecords(JsonNode root) throws JsonProcessingException;

    /**
     * Extracts primary keys from the MongoDB record.
     *
     * @return A list of primary keys.
     */
    default List<String> extractPrimaryKeys() {
        return Collections.singletonList(ID_FIELD);
    }

    /**
     * Determines the extraction mode and retrieves the row accordingly.
     *
     * @param jsonNode The JsonNode representing the MongoDB document.
     * @param schemaBuilder schema builder.
     * @param mongodbConfig Configuration for the MongoDB connection.
     * @return A map representing the extracted row.
     * @throws JsonProcessingException If there's an error during JSON processing.
     */
    default Map<String, String> getExtractRow(
            JsonNode jsonNode,
            CdcSchema.Builder schemaBuilder,
            List<ComputedColumn> computedColumns,
            Configuration mongodbConfig)
            throws JsonProcessingException {
        if (jsonNode == null || jsonNode.isNull()) {
            return null;
        }
        SchemaAcquisitionMode mode = schemaAcquisitionMode(mongodbConfig);
        String document = toDocument(jsonNode, mongodbConfig);
        switch (mode) {
            case SPECIFIED:
                return parseFieldsFromJsonRecord(
                        document,
                        mongodbConfig.get(PARSER_PATH),
                        mongodbConfig.get(FIELD_NAME),
                        computedColumns,
                        schemaBuilder);
            case DYNAMIC:
                return parseAndTypeJsonRow(document, schemaBuilder, computedColumns);
            default:
                throw new RuntimeException("Unsupported extraction mode: " + mode);
        }
    }

    /** Returns the configured {@link SchemaAcquisitionMode}. */
    static SchemaAcquisitionMode schemaAcquisitionMode(Configuration mongodbConfig) {
        return SchemaAcquisitionMode.valueOf(
                mongodbConfig.get(START_MODE).toUpperCase(Locale.ROOT));
    }

    /** Returns the JSON of a MongoDB document with the configured representation of its _id. */
    static String toDocument(JsonNode jsonNode, Configuration mongodbConfig)
            throws JsonProcessingException {
        ObjectNode objectNode =
                JsonSerdeUtil.asSpecificNodeType(jsonNode.asText(), ObjectNode.class);
        JsonNode idNode = objectNode.get(ID_FIELD);
        if (idNode == null) {
            throw new IllegalArgumentException(
                    "The provided MongoDB JSON document does not contain an _id field.");
        }
        JsonNode document =
                mongodbConfig.get(DEFAULT_ID_GENERATION)
                        ? objectNode.set(
                                ID_FIELD,
                                idNode.get(OID_FIELD) == null ? idNode : idNode.get(OID_FIELD))
                        : objectNode;
        return document.toString();
    }

    /** Parses and types a JSON row based on the given parameters. */
    default Map<String, String> parseAndTypeJsonRow(
            String evaluate,
            CdcSchema.Builder schemaBuilder,
            List<ComputedColumn> computedColumns) {
        Map<String, String> parsedRow = JsonSerdeUtil.parseJsonMap(evaluate, String.class);
        return processParsedData(parsedRow, schemaBuilder, computedColumns);
    }

    /** Parses fields from a JSON record based on the given parameters. */
    static Map<String, String> parseFieldsFromJsonRecord(
            String record,
            String fieldPaths,
            String fieldNames,
            List<ComputedColumn> computedColumns,
            CdcSchema.Builder schemaBuilder) {
        return processParsedData(
                parseFields(record, fieldPaths, fieldNames, false), schemaBuilder, computedColumns);
    }

    /**
     * Reads the configured fields from a JSON record. A path that matches nothing reads as NULL,
     * and a JSON null as {@code "{}"}.
     *
     * <p>From the document key of a change event, only a path of property names, such as {@code
     * $.region}, reads the value of the document. Other paths read as NULL. The document key holds
     * a nested shard key field under its dotted name, so a path such as {@code $.a.b} reads NULL.
     */
    static Map<String, String> parseFields(
            String record, String fieldPaths, String fieldNames, boolean documentKey) {
        String[] columnNames = fieldNames.split(",");
        String[] parseNames = fieldPaths.split(",");
        Map<String, String> parsedRow = new HashMap<>();

        for (int i = 0; i < parseNames.length; i++) {
            parsedRow.put(
                    columnNames[i],
                    documentKey
                            ? readDocumentKey(record, parseNames[i])
                            : readPath(record, parseNames[i]));
        }

        return parsedRow;
    }

    @Nullable
    static String readPath(String record, String path) {
        Object value;
        try {
            value = JsonPath.read(record, path);
        } catch (PathNotFoundException e) {
            // A document, or the document key of a delete or update event, does not have to
            // contain every configured field.
            return null;
        }
        return Optional.ofNullable(value).map(Object::toString).orElse("{}");
    }

    @Nullable
    static String readDocumentKey(String documentKey, String path) {
        // With global JsonPath options, such as treating a missing leaf as null, a field the key
        // lacks would read like a value of the document.
        if (!com.jayway.jsonpath.Configuration.defaultConfiguration().getOptions().isEmpty()
                || !PROPERTY_PATH.matcher(JsonPath.compile(path).getPath()).matches()) {
            return null;
        }
        return readPath(documentKey, path);
    }

    /** Processes the parsed data to generate the result map and update field types. */
    static Map<String, String> processParsedData(
            Map<String, String> parsedRow,
            CdcSchema.Builder schemaBuilder,
            List<ComputedColumn> computedColumns) {
        int initialCapacity = parsedRow.size() + computedColumns.size();
        Map<String, String> resultMap = new HashMap<>(initialCapacity);

        parsedRow.forEach(
                (column, value) -> {
                    if (computedColumns.stream()
                            .noneMatch(
                                    c ->
                                            !c.columnName().equals(column)
                                                    && c.matchesColumnName(column))) {
                        schemaBuilder.column(column, DataTypes.STRING());
                        resultMap.put(column, value);
                    }
                });
        computedColumns.forEach(
                computedColumn -> {
                    String columnName = computedColumn.columnName();
                    String computedValue = computedColumn.evalFromRecord(parsedRow);

                    resultMap.put(columnName, computedValue);
                    schemaBuilder.column(columnName, computedColumn.columnType());
                });
        return resultMap;
    }
}
