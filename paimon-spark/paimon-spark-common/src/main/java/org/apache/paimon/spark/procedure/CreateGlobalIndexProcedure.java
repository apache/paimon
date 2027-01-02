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

package org.apache.paimon.spark.procedure;

import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexCompaction;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexerFactory;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.TextMatch;
import org.apache.paimon.spark.globalindex.CentroidGlobalIndexTopoBuilder;
import org.apache.paimon.spark.globalindex.GlobalIndexTopologyBuilder;
import org.apache.paimon.spark.globalindex.GlobalIndexTopologyBuilderUtils;
import org.apache.paimon.spark.utils.SparkProcedureUtils;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.ProcedureUtils;
import org.apache.paimon.utils.StringUtils;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.spark.sql.types.DataTypes.StringType;

/** Procedure to build global index files via Spark. */
public class CreateGlobalIndexProcedure extends BaseProcedure {

    private static final Logger LOG = LoggerFactory.getLogger(CreateGlobalIndexProcedure.class);

    private static final ProcedureParameter[] PARAMETERS =
            new ProcedureParameter[] {
                ProcedureParameter.required("table", DataTypes.StringType),
                ProcedureParameter.required("index_column", DataTypes.StringType),
                ProcedureParameter.required("index_type", DataTypes.StringType),
                ProcedureParameter.optional("partitions", StringType),
                ProcedureParameter.optional("options", DataTypes.StringType),
                ProcedureParameter.optional("extra_fields", StringType)
            };

    private static final StructType OUTPUT_TYPE =
            new StructType(
                    new StructField[] {
                        new StructField("result", DataTypes.BooleanType, true, Metadata.empty())
                    });

    private final boolean compact;

    protected CreateGlobalIndexProcedure(TableCatalog tableCatalog) {
        this(tableCatalog, false);
    }

    protected CreateGlobalIndexProcedure(TableCatalog tableCatalog, boolean compact) {
        super(tableCatalog);
        this.compact = compact;
    }

    @Override
    public ProcedureParameter[] parameters() {
        // extra_fields is specific to creating centroid vector indexes.
        return compact ? Arrays.copyOf(PARAMETERS, PARAMETERS.length - 1) : PARAMETERS;
    }

    @Override
    public StructType outputType() {
        return OUTPUT_TYPE;
    }

    @Override
    public String description() {
        return "Create global index files for a given column.";
    }

    static Options createUserOptions(FileStoreTable table, String optionString) {
        return createUserOptions(table.options(), optionString);
    }

    static Options createUserOptions(Map<String, String> tableOptions, String optionString) {
        HashMap<String, String> parsedOptions = new HashMap<>();
        ProcedureUtils.putAllOptions(parsedOptions, optionString);
        return new Options(tableOptions, parsedOptions);
    }

    static Map<DataField, String> parseExtraFields(
            String json, RowType rowType, DataField vectorField) throws IOException {
        JsonNode fields =
                JsonSerdeUtil.OBJECT_MAPPER_INSTANCE
                        .reader()
                        .with(
                                DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY,
                                DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                        .readTree(json);
        checkArgument(
                fields != null && fields.isObject(),
                "extra_fields must be a JSON object mapping column names to index types.");
        Map<DataField, String> extraFields = new LinkedHashMap<>();
        Iterator<Map.Entry<String, JsonNode>> entries = fields.fields();
        while (entries.hasNext()) {
            Map.Entry<String, JsonNode> entry = entries.next();
            String name = entry.getKey();
            checkArgument(
                    rowType.containsField(name) && !name.equals(vectorField.name()),
                    "Invalid extra field '%s'. Specify a separate column in the table.",
                    name);
            String type = entry.getValue().textValue();
            checkArgument(
                    BitmapGlobalIndexerFactory.IDENTIFIER.equals(type)
                            || TextMatch.INDEX_TYPE.equals(type),
                    "Unsupported index type %s for extra field '%s'. Supported types: bitmap, full-text.",
                    entry.getValue(),
                    name);
            extraFields.put(rowType.getField(name), type);
        }
        return extraFields;
    }

    @Override
    public InternalRow[] call(InternalRow args) {
        Identifier tableIdent = toIdentifier(args.getString(0), PARAMETERS[0].name());
        String column = args.getString(1);
        String indexType = args.getString(2).toLowerCase(Locale.ROOT).trim();
        String partitions =
                (args.isNullAt(3) || StringUtils.isNullOrWhitespaceOnly(args.getString(3)))
                        ? null
                        : args.getString(3);
        String optionString = args.isNullAt(4) ? null : args.getString(4);
        String extraFieldsJson =
                args.numFields() <= 5 || args.isNullAt(5) ? null : args.getString(5);

        String operation = compact ? "compact" : "create";
        LOG.info(
                "Starting to {} index for table {} with partitions: {}",
                operation,
                tableIdent,
                partitions);

        return modifySparkTable(
                tableIdent,
                sparkTable -> {
                    List<String> indexColumns =
                            Arrays.stream(column.split(","))
                                    .map(String::trim)
                                    .filter(s -> !s.isEmpty())
                                    .collect(Collectors.toList());
                    try {
                        org.apache.paimon.table.Table t = sparkTable.getTable();
                        checkArgument(
                                t instanceof FileStoreTable,
                                "Only FileStoreTable supports global indexes.");
                        FileStoreTable table = (FileStoreTable) t;
                        checkArgument(
                                table.coreOptions().rowTrackingEnabled(),
                                "Global indexes require 'row-tracking.enabled=true' on table '%s'.",
                                tableIdent);

                        RowType rowType = table.rowType();
                        checkArgument(!indexColumns.isEmpty(), "At least one column required.");
                        checkArgument(
                                indexColumns.size() == new HashSet<>(indexColumns).size(),
                                "Duplicate index columns are not allowed: %s",
                                indexColumns);
                        // No hard cap on the number of index columns: unlike row-store B-tree
                        // indexes (e.g. MySQL 16, PostgreSQL 32) whose limit comes from composing
                        // columns into a single key, the global index is built on per-type index
                        // frameworks. Whether multiple columns are supported, and any practical
                        // limit, is decided by each index type (single-column types reject
                        // multi-column via UnsupportedOperationException).
                        for (String col : indexColumns) {
                            checkArgument(
                                    rowType.containsField(col),
                                    "Column '%s' does not exist in table '%s'.",
                                    col,
                                    tableIdent);
                        }
                        DataSourceV2Relation relation = createRelation(tableIdent, sparkTable);
                        PartitionPredicate partitionPredicate =
                                SparkProcedureUtils.convertPartitionsToPartitionPredicate(
                                        partitions, table, spark());

                        List<DataField> indexFields =
                                indexColumns.stream()
                                        .map(rowType::getField)
                                        .collect(Collectors.toList());
                        Options userOptions = createUserOptions(table, optionString);
                        if (compact && GlobalIndexCompaction.shouldSkip(indexType, userOptions)) {
                            return new InternalRow[] {newInternalRow(true)};
                        }
                        GlobalIndexBuilderUtils.validateIndexFields(
                                indexType, indexFields, userOptions);
                        GlobalIndexTopologyBuilder topoBuilder =
                                GlobalIndexTopologyBuilderUtils.createTopoBuilder(
                                        indexType,
                                        GlobalIndexer.resolveOptions(
                                                indexType, indexFields, userOptions),
                                        compact);
                        Map<DataField, String> centroidFields = Collections.emptyMap();
                        if (extraFieldsJson != null) {
                            checkArgument(
                                    topoBuilder instanceof CentroidGlobalIndexTopoBuilder
                                            && indexFields.size() == 1,
                                    "extra_fields requires centroid sharding and one vector column in index_column.");
                            centroidFields =
                                    parseExtraFields(extraFieldsJson, rowType, indexFields.get(0));
                            indexFields.addAll(centroidFields.keySet());
                        }

                        RowType projectedRowType = new RowType(rowType.isNullable(), indexFields);
                        RowType readRowType = SpecialFields.rowTypeWithRowId(projectedRowType);
                        List<CommitMessage> indexResults =
                                centroidFields.isEmpty()
                                        ? topoBuilder.buildIndex(
                                                spark(),
                                                relation,
                                                partitionPredicate,
                                                table,
                                                indexType,
                                                readRowType,
                                                indexFields.get(0),
                                                indexFields.subList(1, indexFields.size()),
                                                userOptions)
                                        : ((CentroidGlobalIndexTopoBuilder) topoBuilder)
                                                .buildIndex(
                                                        spark(),
                                                        partitionPredicate,
                                                        table,
                                                        indexType,
                                                        readRowType,
                                                        indexFields.get(0),
                                                        centroidFields,
                                                        userOptions);

                        String commitUser;
                        if (compact) {
                            if (indexResults.isEmpty()) {
                                return new InternalRow[] {newInternalRow(true)};
                            }
                            commitUser = GlobalIndexCompaction.createCommitUser(userOptions);
                            indexResults.replaceAll(GlobalIndexCompaction::toCompactMessage);
                        } else {
                            commitUser =
                                    "global-index-" + indexType + "-create-" + UUID.randomUUID();
                        }
                        try (TableCommitImpl commit = table.newCommit(commitUser)) {
                            commit.commit(indexResults);
                        }

                        return new InternalRow[] {newInternalRow(true)};
                    } catch (Exception e) {
                        throw new RuntimeException(
                                String.format(
                                        "Failed to %s %s index for columns '%s' on table '%s'.",
                                        operation, indexType, indexColumns, tableIdent),
                                e);
                    }
                });
    }

    public static ProcedureBuilder builder() {
        return new BaseProcedure.Builder<CreateGlobalIndexProcedure>() {
            @Override
            public CreateGlobalIndexProcedure doBuild() {
                return new CreateGlobalIndexProcedure(tableCatalog());
            }
        };
    }
}
