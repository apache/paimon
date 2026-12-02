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

package org.apache.paimon.spark;

import org.apache.paimon.TableType;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.utils.JsonSerdeUtil;

import java.util.Optional;

/** Tracks a catalog table owned by a materialized view. */
public final class SparkMaterializedViewIntermediateTable {

    public static final String INTERMEDIATE_TABLE = "materialized-table.intermediate-table";
    public static final String INTERMEDIATE_OWNER = "materialized-table.intermediate-owner";

    private SparkMaterializedViewIntermediateTable() {}

    public static Identifier nameFor(Identifier view) {
        return Identifier.create(view.getDatabaseName(), view.getTableName() + "__mv_groups");
    }

    public static boolean isOwnershipProperty(String key) {
        return INTERMEDIATE_TABLE.equals(key) || INTERMEDIATE_OWNER.equals(key);
    }

    public static Optional<Identifier> linkedTable(FileStoreTable view) {
        return Optional.ofNullable(view.schema().options().get(INTERMEDIATE_TABLE))
                .map(value -> JsonSerdeUtil.fromJson(value, Identifier.class));
    }

    public static boolean isOwnedBy(Table candidate, String owner) {
        return candidate instanceof FileStoreTable
                && ((FileStoreTable) candidate).coreOptions().type() == TableType.TABLE
                && owner.equals(
                        ((FileStoreTable) candidate).schema().options().get(INTERMEDIATE_OWNER));
    }

    public static Optional<Table> load(Catalog catalog, Identifier identifier) {
        catalog.invalidateTable(identifier);
        try {
            return Optional.of(catalog.getTable(identifier));
        } catch (Catalog.TableNotExistException ignored) {
            return Optional.empty();
        }
    }

    static void dropOwnedTable(Catalog catalog, Identifier identifier)
            throws Catalog.TableNotExistException {
        Table table = load(catalog, identifier).orElse(null);
        if (!(table instanceof FileStoreTable)
                || ((FileStoreTable) table).coreOptions().type() != TableType.MATERIALIZED_TABLE) {
            return;
        }

        FileStoreTable view = (FileStoreTable) table;
        Identifier intermediate = linkedTable(view).orElse(null);
        String owner = view.schema().options().get(INTERMEDIATE_OWNER);
        if (intermediate != null
                && owner != null
                && load(catalog, intermediate)
                        .filter(stage -> isOwnedBy(stage, owner))
                        .isPresent()) {
            // A failed owner drop can be retried. Its published result is still readable.
            catalog.dropTable(intermediate, true);
        }
    }
}
