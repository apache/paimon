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

import org.apache.paimon.fs.Path;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.TableStorageSizeCalculator;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.io.IOException;
import java.util.List;

/** Returns the physical size and file count of a Paimon table's own data directories. */
public class TableStorageSizeProcedure extends BaseProcedure {

    private static final ProcedureParameter[] PARAMETERS =
            new ProcedureParameter[] {
                ProcedureParameter.required("table", DataTypes.StringType),
                ProcedureParameter.optional("parallelism", DataTypes.IntegerType)
            };

    private static final StructType OUTPUT_TYPE =
            new StructType(
                    new StructField[] {
                        new StructField(
                                "storage_size_in_bytes",
                                DataTypes.LongType,
                                false,
                                Metadata.empty()),
                        new StructField("file_count", DataTypes.LongType, false, Metadata.empty())
                    });

    private TableStorageSizeProcedure(TableCatalog tableCatalog) {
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
    public InternalRow[] call(InternalRow args) {
        String tableId = args.getString(0);
        Integer parallelism = args.isNullAt(1) ? null : args.getInt(1);
        Preconditions.checkArgument(
                tableId != null && !tableId.isEmpty(),
                "Cannot handle an empty table identifier for argument %s",
                PARAMETERS[0].name());
        Preconditions.checkArgument(
                parallelism == null || parallelism > 0,
                "Parallelism must be positive for argument %s, but is %s",
                PARAMETERS[1].name(),
                parallelism);

        Identifier identifier = toIdentifier(tableId, PARAMETERS[0].name());
        Table table = loadSparkTable(identifier).getTable();
        Preconditions.checkArgument(
                table instanceof FileStoreTable,
                "Table '%s' is not a Paimon file store table",
                tableId);
        FileStoreTable fileStoreTable = (FileStoreTable) table;
        if (fileStoreTable.coreOptions().queryAuthEnabled()) {
            throw new UnsupportedOperationException(
                    "table_storage_size is not supported on a query-auth table");
        }
        try {
            TableStorageSizeCalculator calculator = new TableStorageSizeCalculator(fileStoreTable);
            List<Path> directories = calculator.directories();
            Pair<Long, Long> size = Pair.of(0L, 0L);
            if (!directories.isEmpty()) {
                JavaSparkContext context =
                        JavaSparkContext.fromSparkContext(spark().sparkContext());
                int sparkParallelism =
                        parallelism != null
                                ? parallelism
                                : Math.max(
                                        context.defaultParallelism(),
                                        spark().sessionState().conf().numShufflePartitions());
                size =
                        context.parallelize(
                                        directories, Math.min(directories.size(), sparkParallelism))
                                .map(calculator::calculate)
                                .fold(
                                        Pair.of(0L, 0L),
                                        (left, right) ->
                                                Pair.of(
                                                        Math.addExact(
                                                                left.getLeft(), right.getLeft()),
                                                        Math.addExact(
                                                                left.getRight(),
                                                                right.getRight())));
            }
            return new InternalRow[] {newInternalRow(size.getLeft(), size.getRight())};
        } catch (IOException e) {
            throw new RuntimeException(
                    "Failed to calculate table storage size: " + fileStoreTable.location(), e);
        }
    }

    public static ProcedureBuilder builder() {
        return new BaseProcedure.Builder<TableStorageSizeProcedure>() {
            @Override
            public TableStorageSizeProcedure doBuild() {
                return new TableStorageSizeProcedure(tableCatalog());
            }
        };
    }

    @Override
    public String description() {
        return "Returns the physical size and file count of a table's own data directories.";
    }
}
