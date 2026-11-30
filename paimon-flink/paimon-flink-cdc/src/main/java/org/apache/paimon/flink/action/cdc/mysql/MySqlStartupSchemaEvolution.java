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

package org.apache.paimon.flink.action.cdc.mysql;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.LazyField;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.flink.action.cdc.CdcActionCommonUtils.listCaseConvert;
import static org.apache.paimon.flink.action.cdc.CdcActionCommonUtils.schemaCompatible;
import static org.apache.paimon.utils.StringUtils.toLowerCaseIfNeed;

/** Adds missing source columns before building a MySQL CDC job. */
final class MySqlStartupSchemaEvolution {

    static final String ADD_MISSING_COLUMNS_ON_STARTUP = "add_missing_columns_on_startup";

    private static final Logger LOG = LoggerFactory.getLogger(MySqlStartupSchemaEvolution.class);
    private static final int MAX_RETRIES = 2;

    private MySqlStartupSchemaEvolution() {}

    static FileStoreTable addMissingColumns(
            Catalog catalog,
            Identifier identifier,
            FileStoreTable table,
            Schema expected,
            Schema source,
            boolean caseSensitive,
            Map<String, String> tableConfig)
            throws Catalog.ColumnAlreadyExistException, Catalog.ColumnNotExistException {
        List<SchemaChange> changes =
                schemaChanges(table.schema(), expected, source, caseSensitive, tableConfig);
        for (int retry = 0; !changes.isEmpty(); retry++) {
            validateCompatibility(validateChanges(table, identifier, changes), expected);
            try {
                catalog.alterTable(identifier, changes, false);
            } catch (Catalog.ColumnAlreadyExistException e) {
                table = reload(catalog, identifier);
                changes =
                        schemaChanges(table.schema(), expected, source, caseSensitive, tableConfig);
                if (retry == MAX_RETRIES && !changes.isEmpty()) {
                    throw e;
                }
                continue;
            } catch (Catalog.TableNotExistException e) {
                throw disappeared(identifier, e);
            }
            LOG.info("Added {} MySQL columns to Paimon table {}.", changes.size(), identifier);
            table = reload(catalog, identifier);
            break;
        }
        validateCompatibility(table.schema(), expected);
        return table;
    }

    private static List<SchemaChange> schemaChanges(
            TableSchema target,
            Schema expected,
            Schema source,
            boolean caseSensitive,
            Map<String, String> tableConfig) {
        Set<String> sourceNames =
                source.fields().stream()
                        .map(field -> toLowerCaseIfNeed(field.name(), caseSensitive))
                        .collect(Collectors.toSet());
        // The target's existing keys already have fields in the target schema.
        Set<String> keyNames = new HashSet<>(listCaseConvert(source.primaryKeys(), caseSensitive));
        keyNames.addAll(expected.primaryKeys());
        keyNames.addAll(expected.partitionKeys());
        Arrays.stream(tableConfig.getOrDefault(CoreOptions.BUCKET_KEY.key(), "").split(","))
                .map(String::trim)
                .forEach(keyNames::add);
        Map<String, DataField> targetFields = target.nameToFieldMap();
        List<SchemaChange> changes = new ArrayList<>();
        for (DataField field : expected.fields()) {
            if (targetFields.containsKey(field.name())) {
                continue;
            }
            if (!sourceNames.contains(field.name()) || keyNames.contains(field.name())) {
                throw new IncompatibleSchemaException(
                        "Cannot automatically add key or generated field '" + field.name() + "'.");
            }
            changes.add(
                    SchemaChange.addColumn(
                            field.name(), field.type().copy(true), columnComment(field)));
        }
        return changes;
    }

    private static void validateCompatibility(TableSchema target, Schema expected) {
        if (!schemaCompatible(target, expected.fields())) {
            throw new IncompatibleSchemaException(
                    "Existing columns must be compatible before adding missing columns.");
        }
    }

    private static TableSchema validateChanges(
            FileStoreTable table, Identifier identifier, List<SchemaChange> changes)
            throws Catalog.ColumnAlreadyExistException, Catalog.ColumnNotExistException {
        try {
            return SchemaManager.generateTableSchema(
                    table.schema(),
                    changes,
                    new LazyField<>(() -> table.snapshotManager().latestSnapshot() != null),
                    new LazyField<>(() -> identifier));
        } catch (IllegalArgumentException
                | IllegalStateException
                | UnsupportedOperationException e) {
            throw new IncompatibleSchemaException(e.getMessage(), e);
        }
    }

    private static String columnComment(DataField field) {
        String comment = field.description();
        if (comment != null) {
            String trimmed = comment.trim();
            // Paimon interprets these prefixes as type conversion directives in ADD COLUMN.
            if (trimmed.startsWith("__BLOB")
                    || trimmed.startsWith("__VIDEO")
                    || trimmed.startsWith("__VECTOR")) {
                return null;
            }
        }
        return comment;
    }

    private static FileStoreTable reload(Catalog catalog, Identifier identifier) {
        catalog.invalidateTable(identifier);
        try {
            return (FileStoreTable) catalog.getTable(identifier);
        } catch (Catalog.TableNotExistException e) {
            throw disappeared(identifier, e);
        }
    }

    private static IllegalStateException disappeared(
            Identifier identifier, Catalog.TableNotExistException cause) {
        return new IllegalStateException(
                "Paimon table " + identifier + " disappeared during CDC startup schema evolution.",
                cause);
    }

    static final class IncompatibleSchemaException extends IllegalArgumentException {

        private static final long serialVersionUID = 1L;

        IncompatibleSchemaException(String message) {
            this(message, null);
        }

        IncompatibleSchemaException(String message, Throwable cause) {
            super("Paimon schema and source table schema are not compatible. " + message, cause);
        }
    }
}
