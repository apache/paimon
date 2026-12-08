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

import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.utils.ProcedureUtils;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.util.HashMap;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.spark.sql.types.DataTypes.StringType;

/** Drop selected manifest column statistics without compacting manifests or data files. */
public class DropColumnStatsProcedure extends BaseProcedure {

    private static final ProcedureParameter[] PARAMETERS =
            new ProcedureParameter[] {
                ProcedureParameter.required("table", StringType),
                ProcedureParameter.required("columns", StringType),
                ProcedureParameter.optional("options", StringType)
            };
    private static final StructType OUTPUT_TYPE =
            new StructType(
                    new StructField[] {
                        new StructField("result", DataTypes.BooleanType, true, Metadata.empty())
                    });

    protected DropColumnStatsProcedure(TableCatalog catalog) {
        super(catalog);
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
        Identifier identifier = toIdentifier(args.getString(0), PARAMETERS[0].name());
        checkArgument(!args.isNullAt(1), "Stats columns must not be null.");
        String columns = args.getString(1);
        String options = args.isNullAt(2) ? null : args.getString(2);
        HashMap<String, String> dynamicOptions = new HashMap<>();
        ProcedureUtils.putAllOptions(dynamicOptions, options);
        FileStoreTable table =
                ((FileStoreTable) loadSparkTable(identifier).getTable()).copy(dynamicOptions);
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.dropColumnStats(ProcedureUtils.parseColumnNames(columns));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return new InternalRow[] {newInternalRow(true)};
    }

    @Override
    public String description() {
        return "Drop selected column statistics from the latest snapshot of an append table.";
    }

    public static ProcedureBuilder builder() {
        return new Builder<DropColumnStatsProcedure>() {
            @Override
            public DropColumnStatsProcedure doBuild() {
                return new DropColumnStatsProcedure(tableCatalog());
            }
        };
    }
}
