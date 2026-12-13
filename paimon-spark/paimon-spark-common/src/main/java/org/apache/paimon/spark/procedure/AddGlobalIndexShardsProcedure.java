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

import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.spark.globalindex.CentroidGlobalIndexTopoBuilder;
import org.apache.paimon.spark.utils.SparkProcedureUtils;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.types.DataField;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.util.List;
import java.util.Locale;
import java.util.UUID;

import static org.apache.paimon.spark.procedure.CreateGlobalIndexProcedure.createUserOptions;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.spark.sql.types.DataTypes.BooleanType;
import static org.apache.spark.sql.types.DataTypes.StringType;

/** Indexes additional rows in partitions with a centroid vector index. */
public class AddGlobalIndexShardsProcedure extends BaseProcedure {

    private static final ProcedureParameter[] PARAMETERS = {
        ProcedureParameter.required("table", StringType),
        ProcedureParameter.required("index_column", StringType),
        ProcedureParameter.required("index_type", StringType),
        ProcedureParameter.optional("partitions", StringType),
        ProcedureParameter.optional("options", StringType)
    };

    private static final StructType OUTPUT_TYPE =
            new StructType(
                    new StructField[] {
                        new StructField("result", BooleanType, true, Metadata.empty())
                    });

    protected AddGlobalIndexShardsProcedure(TableCatalog tableCatalog) {
        super(tableCatalog);
    }

    @Override
    public ProcedureParameter[] parameters() {
        return PARAMETERS;
    }

    @Override
    public StructType outputType() {
        return OUTPUT_TYPE;
    }

    @Override
    public String description() {
        return "Add shards for unindexed rows to a centroid vector index.";
    }

    @Override
    public InternalRow[] call(InternalRow args) {
        Identifier identifier = toIdentifier(args.getString(0), PARAMETERS[0].name());
        String column = args.getString(1);
        String indexType = args.getString(2).trim().toLowerCase(Locale.ROOT);
        String partitions = args.isNullAt(3) ? null : args.getString(3);
        String options = args.isNullAt(4) ? null : args.getString(4);

        return modifySparkTableRefreshingCacheOnFailure(
                identifier,
                sparkTable -> {
                    checkArgument(
                            sparkTable.getTable() instanceof FileStoreTable,
                            "Expected a FileStoreTable.");
                    FileStoreTable table = (FileStoreTable) sparkTable.getTable();
                    checkArgument(
                            table.rowType().containsField(column),
                            "Column '%s' does not exist.",
                            column);
                    DataField field = table.rowType().getField(column);
                    PartitionPredicate partitionFilter =
                            SparkProcedureUtils.convertPartitionsToPartitionPredicate(
                                    partitions, table, spark());
                    try {
                        List<CommitMessage> messages =
                                CentroidGlobalIndexTopoBuilder.appendShards(
                                        spark(),
                                        table,
                                        indexType,
                                        field,
                                        partitionFilter,
                                        createUserOptions(table, options));
                        if (!messages.isEmpty()) {
                            try (TableCommitImpl commit =
                                    table.newCommit(
                                            "global-index-add-shards-" + UUID.randomUUID())) {
                                commit.commit(messages);
                            }
                        }
                        return new InternalRow[] {newInternalRow(true)};
                    } catch (Exception e) {
                        throw new RuntimeException(
                                "Failed to add centroid index shards to " + identifier, e);
                    }
                });
    }

    public static ProcedureBuilder builder() {
        return new BaseProcedure.Builder<AddGlobalIndexShardsProcedure>() {
            @Override
            public AddGlobalIndexShardsProcedure doBuild() {
                return new AddGlobalIndexShardsProcedure(tableCatalog());
            }
        };
    }
}
