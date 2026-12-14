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
import org.apache.paimon.flink.sink.cdc.CdcRecord;
import org.apache.paimon.flink.sink.cdc.CdcSchema;
import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecord;
import org.apache.paimon.types.RowKind;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import org.apache.flink.cdc.connectors.mongodb.source.config.MongoDBSourceOptions;
import org.apache.flink.configuration.Configuration;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.paimon.flink.action.cdc.mongodb.MongoDBActionUtils.FIELD_NAME;
import static org.apache.paimon.flink.action.cdc.mongodb.MongoDBActionUtils.PARSER_PATH;
import static org.apache.paimon.flink.action.cdc.mongodb.strategy.MongoVersionStrategy.parseFields;
import static org.apache.paimon.flink.action.cdc.mongodb.strategy.MongoVersionStrategy.processParsedData;
import static org.apache.paimon.flink.action.cdc.mongodb.strategy.MongoVersionStrategy.schemaAcquisitionMode;
import static org.apache.paimon.flink.action.cdc.mongodb.strategy.MongoVersionStrategy.toDocument;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Implementation class for extracting records from MongoDB versions greater than 4.x and less than
 * 6.x.
 */
public class Mongo4VersionStrategy implements MongoVersionStrategy {

    private static final String FIELD_TYPE = "operationType";
    private static final String FIELD_DATA = "fullDocument";
    private static final String FIELD_KEY = "documentKey";
    private static final String OP_UPDATE = "update";
    private static final String OP_INSERT = "insert";
    private static final String OP_REPLACE = "replace";
    private static final String OP_DELETE = "delete";
    private final String databaseName;
    private final String collection;
    private final Configuration mongodbConfig;
    private final List<ComputedColumn> computedColumns;

    public Mongo4VersionStrategy(
            String databaseName,
            String collection,
            List<ComputedColumn> computedColumns,
            Configuration mongodbConfig) {
        this.databaseName = databaseName;
        this.collection = collection;
        this.mongodbConfig = mongodbConfig;
        this.computedColumns = computedColumns;
    }

    /**
     * Extracts records from the provided JsonNode based on the MongoDB version strategy.
     *
     * @param root The root JsonNode containing the MongoDB record.
     * @return A list of RichCdcMultiplexRecord extracted from the root node.
     * @throws JsonProcessingException If there's an error during JSON processing.
     */
    @Override
    public List<RichCdcMultiplexRecord> extractRecords(JsonNode root)
            throws JsonProcessingException {
        String op = root.get(FIELD_TYPE).asText();
        JsonNode fullDocument = root.get(FIELD_DATA);
        JsonNode documentKey = root.get(FIELD_KEY);
        return handleOperation(op, fullDocument, documentKey);
    }

    /**
     * Handles the MongoDB operation type and processes the document accordingly.
     *
     * @param op The operation type (e.g., insert, update, replace).
     * @param fullDocument The JsonNode representing the full MongoDB document.
     * @return A list of RichCdcMultiplexRecord based on the operation type.
     * @throws JsonProcessingException If there's an error during JSON processing.
     */
    private List<RichCdcMultiplexRecord> handleOperation(
            String op, JsonNode fullDocument, JsonNode documentKey) throws JsonProcessingException {
        List<RichCdcMultiplexRecord> records = new ArrayList<>();

        boolean fullChangelog =
                mongodbConfig.get(MongoDBSourceOptions.FULL_DOCUMENT_PRE_POST_IMAGE);
        switch (op) {
            case OP_INSERT:
                // During a snapshot, Flink CDC turns a concurrent update into an insert. Without
                // its post-image the insert would drop the document.
                if (fullChangelog && !hasDocument(fullDocument)) {
                    throw missingPostImage(op, true);
                }
                RichCdcMultiplexRecord insertRecord =
                        processRecord(fullDocument, RowKind.INSERT, false);
                if (insertRecord != null) {
                    records.add(insertRecord);
                }
                break;
            case OP_REPLACE:
            case OP_UPDATE:
                // A key-only retraction without the replacement would remove a document whose
                // shard key changed within the same shard. With full changelog, a missing
                // post-image does not mean the document was deleted, in either schema mode.
                if (!hasDocument(fullDocument)
                        && (fullChangelog
                                || schemaAcquisitionMode(mongodbConfig)
                                        == SchemaAcquisitionMode.SPECIFIED)) {
                    throw missingPostImage(op, fullChangelog);
                }
                // Before version 6.0 of MongoDB, it was not possible to obtain 'Update Before'
                // information. Therefore, data is first deleted using the primary key '_id', and
                // then inserted.
                records.add(processRetraction(op, documentKey));
                RichCdcMultiplexRecord updateRecord =
                        processRecord(fullDocument, RowKind.INSERT, false);
                if (updateRecord != null) {
                    records.add(updateRecord);
                }
                break;
            case OP_DELETE:
                records.add(processRetraction(op, documentKey));
                break;
            default:
                throw new UnsupportedOperationException("Unknown record type: " + op);
        }
        return records;
    }

    private static boolean hasDocument(JsonNode fullDocument) {
        return fullDocument != null && !fullDocument.isNull();
    }

    private IllegalArgumentException missingPostImage(String op, boolean fullChangelog) {
        String event =
                String.format(
                        "MongoDB %s event of %s.%s has no fullDocument",
                        op, databaseName, collection);
        String restart =
                ", then run the job again into empty tables, every table it writes, with "
                        + "'scan.startup.mode' = 'initial'. Restoring the job replays this change, "
                        + "and a new snapshot does not remove rows deleted since then.";
        if (fullChangelog) {
            return new IllegalArgumentException(
                    event
                            + ". Its post-image is not available: changeStreamPreAndPostImages "
                            + "was not enabled on the collection when the change happened, or "
                            + "the image expired. Enable it on every collection the job reads, "
                            + "including collections created later"
                            + restart);
        }
        return new IllegalArgumentException(
                event
                        + ", so specified mode cannot retract the old row without its "
                        + "replacement. Enable changeStreamPreAndPostImages on every collection "
                        + "the job reads (MongoDB 6.0 or later), set '"
                        + MongoDBSourceOptions.FULL_DOCUMENT_PRE_POST_IMAGE.key()
                        + "' = 'true'"
                        + restart);
    }

    private RichCdcMultiplexRecord processRetraction(String operation, JsonNode documentKey)
            throws JsonProcessingException {
        checkArgument(
                documentKey != null && !documentKey.isNull(),
                "MongoDB %s event is missing documentKey.",
                operation);
        return processRecord(documentKey, RowKind.DELETE, true);
    }

    /**
     * Processes a JSON record based on the specified parameters and returns a
     * RichCdcMultiplexRecord object.
     *
     * @param fullDocument the JSON node containing the full document to be processed.
     * @param rowKind the kind of row to be processed (e.g., insert, update, delete).
     * @param documentKey whether the JSON node is the document key of the event.
     * @throws JsonProcessingException if there is an error in processing the JSON document.
     * @return a RichCdcMultiplexRecord object that contains the processed record information.
     */
    private RichCdcMultiplexRecord processRecord(
            JsonNode fullDocument, RowKind rowKind, boolean documentKey)
            throws JsonProcessingException {
        // Only specified mode marks the fields it read from the document key, so that the sink
        // rejects a retraction it cannot apply. Dynamic mode keeps writing it.
        if (documentKey
                && schemaAcquisitionMode(mongodbConfig) == SchemaAcquisitionMode.SPECIFIED) {
            return processDocumentKey(fullDocument, rowKind);
        }
        CdcSchema.Builder schemaBuilder = CdcSchema.newBuilder();
        Map<String, String> record =
                getExtractRow(fullDocument, schemaBuilder, computedColumns, mongodbConfig);
        if (record == null) {
            return null;
        }
        schemaBuilder.primaryKey(extractPrimaryKeys());
        return new RichCdcMultiplexRecord(
                databaseName, collection, schemaBuilder.build(), new CdcRecord(rowKind, record));
    }

    private RichCdcMultiplexRecord processDocumentKey(JsonNode documentKey, RowKind rowKind)
            throws JsonProcessingException {
        Map<String, String> parsedRow =
                parseFields(
                        toDocument(documentKey, mongodbConfig),
                        mongodbConfig.get(PARSER_PATH),
                        mongodbConfig.get(FIELD_NAME),
                        true);
        CdcSchema.Builder schemaBuilder = CdcSchema.newBuilder();
        Map<String, String> record = processParsedData(parsedRow, schemaBuilder, computedColumns);
        schemaBuilder.primaryKey(extractPrimaryKeys());
        return new RichCdcMultiplexRecord(
                databaseName,
                collection,
                schemaBuilder.build(),
                CdcRecord.withKnownFields(rowKind, record, knownFields(parsedRow)));
    }

    /**
     * The fields read from the document key, and the computed columns computed from them alone. A
     * computed column with the name of a field replaces it.
     */
    private Set<String> knownFields(Map<String, String> parsedRow) {
        Set<String> keyFields = new HashSet<>();
        parsedRow.forEach(
                (field, value) -> {
                    if (value != null) {
                        keyFields.add(field);
                    }
                });
        Set<String> knownFields = new HashSet<>(keyFields);
        for (ComputedColumn column : computedColumns) {
            knownFields.removeIf(column::matchesColumnName);
        }
        for (ComputedColumn column : computedColumns) {
            if (column.isComputedFrom(parsedRow.keySet(), keyFields)) {
                knownFields.add(column.columnName());
            }
        }
        return knownFields;
    }
}
