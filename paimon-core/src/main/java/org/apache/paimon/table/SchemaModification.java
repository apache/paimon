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

import javax.annotation.Nullable;

import java.util.List;

/** Handler to alter table schema via catalog. */
public interface SchemaModification extends AutoCloseable {

    void alterSchema(List<SchemaChange> changes) throws Exception;

    default void alterSchema(List<SchemaChange> changes, @Nullable Long expectedBaseSchemaId)
            throws Exception {
        alterSchema(changes);
    }

    static SchemaModification create(Catalog catalog, Identifier identifier) {
        return new SchemaModification() {

            @Override
            public void alterSchema(List<SchemaChange> changes) throws Exception {
                catalog.alterTable(identifier, changes, false);
            }

            @Override
            public void alterSchema(List<SchemaChange> changes, @Nullable Long expectedBaseSchemaId)
                    throws Exception {
                if (expectedBaseSchemaId == null) {
                    catalog.alterTable(identifier, changes, false);
                } else {
                    catalog.alterTable(identifier, changes, false, expectedBaseSchemaId);
                }
            }

            @Override
            public void close() throws Exception {
                catalog.close();
            }
        };
    }
}
