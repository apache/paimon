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

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.types.DataTypes.LongType;
import static org.apache.spark.sql.types.DataTypes.StringType;

/** Refreshes a ROW Data Evolution table from its stored SQL definition. */
public class RefreshMaterializedTableProcedure extends BaseProcedure {

    private static final ProcedureParameter[] PARAMETERS = {
        ProcedureParameter.required("table", StringType)
    };

    private RefreshMaterializedTableProcedure(TableCatalog catalog) {
        super(catalog);
    }

    @Override
    public ProcedureParameter[] parameters() {
        return PARAMETERS;
    }

    @Override
    public StructType outputType() {
        return new StructType().add("source_snapshot_id", LongType, false);
    }

    @Override
    public InternalRow[] call(InternalRow args) {
        Identifier ident = toIdentifier(args.getString(0), "table");
        return modifySparkTableRefreshingCacheOnFailure(
                ident,
                table -> {
                    try {
                        long snapshotId =
                                SparkMaterializedTableRefresh.refresh(
                                        spark(), tableCatalog().name(), ident, table);
                        return new InternalRow[] {newInternalRow(snapshotId)};
                    } catch (RuntimeException e) {
                        throw e;
                    } catch (Exception e) {
                        throw new RuntimeException("Failed to refresh " + ident, e);
                    }
                });
    }

    @Override
    public String description() {
        return "Refresh a ROW materialized table from its stored Data Evolution SELECT.";
    }

    public static ProcedureBuilder builder() {
        return new Builder<RefreshMaterializedTableProcedure>() {
            @Override
            public RefreshMaterializedTableProcedure doBuild() {
                return new RefreshMaterializedTableProcedure(tableCatalog());
            }
        };
    }
}
