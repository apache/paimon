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
import org.apache.paimon.table.Table;
import org.apache.paimon.tag.TagRepacker;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.types.StructType;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.spark.sql.types.DataTypes.BooleanType;
import static org.apache.spark.sql.types.DataTypes.LongType;
import static org.apache.spark.sql.types.DataTypes.StringType;

/** Preview or prune obsolete column file references from historical tags. */
public class RepackTagsProcedure extends BaseProcedure {
    private static final ProcedureParameter[] PARAMETERS = {
        ProcedureParameter.required("table", StringType),
        ProcedureParameter.optional("dry_run", BooleanType),
        ProcedureParameter.optional("tag", StringType)
    };

    private RepackTagsProcedure(TableCatalog tableCatalog) {
        super(tableCatalog);
    }

    @Override
    public ProcedureParameter[] parameters() {
        return PARAMETERS;
    }

    @Override
    public StructType outputType() {
        return new StructType().add("obsolete_file_references", LongType, false);
    }

    @Override
    public InternalRow[] call(InternalRow args) {
        Identifier id = toIdentifier(args.getString(0), PARAMETERS[0].name());
        boolean dryRun = args.isNullAt(1) || args.getBoolean(1);
        String tag = args.isNullAt(2) ? null : args.getString(2);
        if (dryRun) {
            return repack(loadSparkTable(id).getTable(), tag, true);
        }
        return modifyPaimonTable(id, table -> repack(table, tag, false));
    }

    private InternalRow[] repack(Table table, @Nullable String tag, boolean dryRun) {
        checkArgument(table instanceof FileStoreTable, "repack_tags requires a file store table.");
        try {
            long count = new TagRepacker((FileStoreTable) table).repack(tag, dryRun);
            return new InternalRow[] {newInternalRow(count)};
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public String description() {
        return "RepackTagsProcedure";
    }

    public static ProcedureBuilder builder() {
        return new Builder<RepackTagsProcedure>() {
            @Override
            public RepackTagsProcedure doBuild() {
                return new RepackTagsProcedure(tableCatalog());
            }
        };
    }
}
