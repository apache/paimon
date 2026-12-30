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

package org.apache.paimon.table;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;

import java.util.List;

/** Handler to alter table schema via catalog. */
public interface SchemaModification extends AutoCloseable {

    void alterSchema(List<SchemaChange> changes) throws Exception;

    /**
     * Atomically apply {@code changes} only if the latest schema still matches {@code
     * expectedBaseSchema}.
     *
     * @return {@code true} if applied, or {@code false} if the schema changed concurrently.
     */
    default boolean alterSchema(TableSchema expectedBaseSchema, List<SchemaChange> changes)
            throws Exception {
        throw new UnsupportedOperationException(
                getClass().getSimpleName() + " does not support conditional schema alteration.");
    }

    static SchemaModification create(Catalog catalog, Identifier identifier) {
        return new SchemaModification() {

            @Override
            public void alterSchema(List<SchemaChange> changes) throws Exception {
                catalog.alterTable(identifier, changes, false);
            }

            @Override
            public boolean alterSchema(TableSchema expectedBaseSchema, List<SchemaChange> changes)
                    throws Exception {
                return catalog.alterTable(identifier, expectedBaseSchema, changes, false);
            }

            @Override
            public void close() throws Exception {
                catalog.close();
            }
        };
    }
}
