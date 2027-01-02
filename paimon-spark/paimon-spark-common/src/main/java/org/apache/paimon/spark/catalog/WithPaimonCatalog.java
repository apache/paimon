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

package org.apache.paimon.spark.catalog;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.spark.utils.CatalogUtils;

import org.apache.spark.sql.connector.catalog.Identifier;

/** With paimon catalog. */
public interface WithPaimonCatalog {
    Catalog paimonCatalog();

    String paimonCatalogName();

    default String getDatabaseNameFromNamespace(String[] namespace) {
        CatalogUtils.checkNamespace(namespace, paimonCatalogName());
        return namespace[0];
    }

    default org.apache.paimon.catalog.Identifier parseIdentifier(String fullName) {
        return org.apache.paimon.catalog.Identifier.fromString(fullName);
    }

    default org.apache.paimon.catalog.Identifier toPaimonIdentifier(Identifier ident) {
        return org.apache.paimon.catalog.Identifier.create(
                getDatabaseNameFromNamespace(ident.namespace()), ident.name());
    }
}
