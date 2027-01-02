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

import org.apache.paimon.spark.catalog.WithPaimonCatalog;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.types.DataTypes.StringType;

/** Spark procedure to delete a branch. */
public class DeleteBranchProcedure extends BaseProcedure {

    private static final ProcedureParameter[] PARAMETERS =
            new ProcedureParameter[] {
                ProcedureParameter.required("table", StringType),
                ProcedureParameter.required("branch", StringType)
            };

    private static final StructType OUTPUT_TYPE =
            new StructType(
                    new StructField[] {
                        new StructField("result", DataTypes.BooleanType, true, Metadata.empty())
                    });

    protected DeleteBranchProcedure(TableCatalog tableCatalog) {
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
        Identifier tableIdent = toIdentifier(args.getString(0), PARAMETERS[0].name());
        String branchStr = args.getString(1);
        InternalRow[] result =
                modifyPaimonTable(
                        tableIdent,
                        table -> {
                            table.deleteBranches(branchStr);
                            InternalRow outputRow = newInternalRow(true);
                            return new InternalRow[] {outputRow};
                        });
        WithPaimonCatalog sparkCatalog = (WithPaimonCatalog) tableCatalog();
        sparkCatalog
                .paimonCatalog()
                .invalidateTable(
                        new org.apache.paimon.catalog.Identifier(
                                sparkCatalog.getDatabaseNameFromNamespace(tableIdent.namespace()),
                                tableIdent.name(),
                                branchStr));
        return result;
    }

    public static ProcedureBuilder builder() {
        return new BaseProcedure.Builder<DeleteBranchProcedure>() {
            @Override
            public DeleteBranchProcedure doBuild() {
                return new DeleteBranchProcedure(tableCatalog());
            }
        };
    }

    @Override
    public String description() {
        return "DeleteBranchProcedure";
    }
}
