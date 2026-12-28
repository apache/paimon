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

package org.apache.paimon.flink.action.cdc;

import org.apache.paimon.types.DataField;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Resolves the computed columns of a database synchronization against the fields of each source
 * table. The fields of a table are known only when a record of that table arrives, so the computed
 * columns are built from the fields carried by the record instead of the fields given to the
 * action.
 *
 * <p>The result is cached per source database and table and rebuilt when the fields or their types
 * change, because a computed column may depend on a source field and its type. A table which the
 * action discards because of {@code --including_dbs} / {@code --including_tables} is never
 * resolved, so a record of such a table cannot fail the job. A referenced field which is absent
 * from the record that discovers a table is reported as an error; records arriving later may omit
 * the field, in which case the column evaluates to null.
 */
public class ComputedColumnResolver implements Serializable {

    private static final long serialVersionUID = 1L;

    private final List<String> computedColumnArgs;
    private final CdcMetadataConverter[] metadataConverters;
    private final boolean caseSensitive;
    @Nullable private final SourceTableFilter sourceTableFilter;
    private transient Map<TableKey, List<ComputedColumn>> columnsByTable;
    private transient Map<TableKey, List<DataField>> fieldsByTable;

    public ComputedColumnResolver(
            List<String> computedColumnArgs,
            CdcMetadataConverter[] metadataConverters,
            boolean caseSensitive) {
        this(computedColumnArgs, metadataConverters, caseSensitive, null);
    }

    public ComputedColumnResolver(
            List<String> computedColumnArgs,
            CdcMetadataConverter[] metadataConverters,
            boolean caseSensitive,
            @Nullable SourceTableFilter sourceTableFilter) {
        this.computedColumnArgs = new ArrayList<>(computedColumnArgs);
        this.metadataConverters =
                metadataConverters == null ? new CdcMetadataConverter[0] : metadataConverters;
        this.caseSensitive = caseSensitive;
        this.sourceTableFilter = sourceTableFilter;
    }

    /**
     * Returns the computed columns resolved against the fields of a record, which are the fields of
     * the table the record belongs to. An empty list is returned for a table which the action
     * discards, because such a record is dropped by the sink and its columns are never evaluated.
     */
    public List<ComputedColumn> resolve(
            @Nullable String databaseName, @Nullable String tableName, List<DataField> fields) {
        if (computedColumnArgs.isEmpty()) {
            return Collections.emptyList();
        }

        if (sourceTableFilter != null && !sourceTableFilter.isIncluded(databaseName, tableName)) {
            return Collections.emptyList();
        }

        TableKey key = new TableKey(databaseName, tableName);
        List<ComputedColumn> resolved = columns().get(key);
        if (resolved != null && sameFields(fields().get(key), fields)) {
            return resolved;
        }

        List<ComputedColumn> columns =
                ComputedColumnUtils.buildComputedColumns(
                        computedColumnArgs, fields, metadataConverters, caseSensitive, true);
        if (!allResolved(columns)) {
            if (resolved != null) {
                // A later record of the table may carry fewer fields than the record which
                // discovered it. The types resolved from that record stay valid.
                return resolved;
            }
            throw unresolvedReference(key, fields, columns);
        }

        columns().put(key, columns);
        fields().put(key, fields);
        return columns;
    }

    private IllegalArgumentException unresolvedReference(
            TableKey key, List<DataField> fields, List<ComputedColumn> columns) {
        ComputedColumn unresolved = null;
        for (ComputedColumn column : columns) {
            if (!column.isResolved()) {
                unresolved = column;
                break;
            }
        }
        List<String> availableFields = new ArrayList<>();
        for (DataField field : fields) {
            availableFields.add(field.name());
        }
        for (CdcMetadataConverter converter : metadataConverters) {
            availableFields.add(converter.columnName());
        }
        return new IllegalArgumentException(
                String.format(
                        "Computed column '%s' of table '%s' references '%s', which is neither a "
                                + "source field of the table, nor a metadata column, nor a computed "
                                + "column that can be resolved. Fields of the record are: %s.",
                        unresolved.columnName(),
                        key.name(),
                        unresolved.fieldReference(),
                        availableFields));
    }

    private static boolean allResolved(List<ComputedColumn> columns) {
        for (ComputedColumn column : columns) {
            if (!column.isResolved()) {
                return false;
            }
        }
        return true;
    }

    /** The field names and types decide whether the cached columns are still valid. */
    private static boolean sameFields(@Nullable List<DataField> cached, List<DataField> fields) {
        if (cached == null || cached.size() != fields.size()) {
            return false;
        }
        for (int i = 0; i < cached.size(); i++) {
            DataField cachedField = cached.get(i);
            DataField field = fields.get(i);
            if (!cachedField.name().equals(field.name())
                    || !cachedField.type().equals(field.type())) {
                return false;
            }
        }
        return true;
    }

    private Map<TableKey, List<ComputedColumn>> columns() {
        if (columnsByTable == null) {
            columnsByTable = new HashMap<>();
        }
        return columnsByTable;
    }

    private Map<TableKey, List<DataField>> fields() {
        if (fieldsByTable == null) {
            fieldsByTable = new HashMap<>();
        }
        return fieldsByTable;
    }

    /** A table of one source database, the two together identify the fields of a source table. */
    private static class TableKey implements Serializable {

        private static final long serialVersionUID = 1L;

        @Nullable private final String database;
        @Nullable private final String table;

        private TableKey(@Nullable String database, @Nullable String table) {
            this.database = database;
            this.table = table;
        }

        private String name() {
            return database == null ? String.valueOf(table) : database + "." + table;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            TableKey tableKey = (TableKey) o;
            return Objects.equals(database, tableKey.database)
                    && Objects.equals(table, tableKey.table);
        }

        @Override
        public int hashCode() {
            return Objects.hash(database, table);
        }
    }

    /**
     * The source database and table patterns of the action. Such a filter is applied before a table
     * is resolved, matching the records which the sink synchronizes.
     */
    public static class SourceTableFilter implements Serializable {

        private static final long serialVersionUID = 1L;

        @Nullable private final Pattern includingDbs;
        @Nullable private final Pattern excludingDbs;
        @Nullable private final Pattern includingTables;
        @Nullable private final Pattern excludingTables;

        public SourceTableFilter(
                @Nullable String includingDbs,
                @Nullable String excludingDbs,
                @Nullable String includingTables,
                @Nullable String excludingTables) {
            this.includingDbs = compile(includingDbs);
            this.excludingDbs = compile(excludingDbs);
            this.includingTables = compile(includingTables);
            this.excludingTables = compile(excludingTables);
        }

        public boolean isIncluded(@Nullable String database, @Nullable String table) {
            return isIncluded(includingDbs, excludingDbs, database)
                    && isIncluded(includingTables, excludingTables, table);
        }

        /** An incomplete record passes validation, the sink rejects it when it needs the names. */
        private static boolean isIncluded(
                @Nullable Pattern including, @Nullable Pattern excluding, @Nullable String value) {
            if (value == null) {
                return true;
            }
            if (including != null && !including.matcher(value).matches()) {
                return false;
            }
            return excluding == null || !excluding.matcher(value).matches();
        }

        @Nullable
        private static Pattern compile(@Nullable String pattern) {
            return pattern == null || pattern.isEmpty() ? null : Pattern.compile(pattern);
        }
    }
}
