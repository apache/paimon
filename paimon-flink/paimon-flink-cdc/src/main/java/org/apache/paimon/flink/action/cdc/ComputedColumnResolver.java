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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

import static org.apache.paimon.utils.StringUtils.toLowerCaseIfNeed;

/**
 * Resolves the computed columns of a database synchronization against the fields of each source
 * table. The fields of a table are known only when a record of that table arrives, so the computed
 * columns are built from the fields carried by the record instead of the fields given to the
 * action.
 *
 * <p>The fields known for a source database and table accumulate over the records of that table. A
 * record only carries the types of the fields it contains, so an input which is absent from a
 * sparse record keeps the type resolved earlier, while the whole dependency chain is re-resolved
 * with the types present in this record. The result is cached until the known fields change.
 *
 * <p>A table which the action discards because of {@code --including_dbs} / {@code
 * --including_tables} is never resolved, so a record of such a table cannot fail the job. A
 * referenced field which is unknown for a table is reported as an error; records arriving later may
 * omit the field, in which case the column evaluates to null. The known fields can be checkpointed
 * with {@link #snapshot()} and {@link #restore(List)}, so a record which is preceded by a sparse
 * record after a restart still resolves against the fields known before the restart.
 */
public class ComputedColumnResolver implements Serializable {

    private static final long serialVersionUID = 1L;

    private final List<String> computedColumnArgs;
    private final CdcMetadataConverter[] metadataConverters;
    private final boolean caseSensitive;
    @Nullable private final SourceTableFilter sourceTableFilter;
    private transient Map<TableKey, LinkedHashMap<String, DataField>> inputFieldsByTable;
    private transient Map<TableKey, ResolvedColumns> resolvedByTable;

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

    /** Whether the names of the source fields are case sensitive. */
    public boolean isCaseSensitive() {
        return caseSensitive;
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
        // A sparse record may omit the inputs of some expressions. The inputs present in this
        // record replace the known types, so the whole chain is re-resolved when a type changes.
        List<DataField> knownFields = registerFields(key, fields);

        ResolvedColumns resolved = resolved().get(key);
        if (resolved != null && sameFields(resolved.fields, knownFields)) {
            return resolved.columns;
        }

        List<ComputedColumn> columns =
                ComputedColumnUtils.buildComputedColumns(
                        computedColumnArgs, knownFields, metadataConverters, caseSensitive, true);
        if (!allResolved(columns)) {
            throw unresolvedReference(key, knownFields, columns);
        }

        resolved().put(key, new ResolvedColumns(knownFields, columns));
        return columns;
    }

    /**
     * Returns the field known for a table, which may be a field the current record omits, or null
     * when the table has never provided it. A computed column which recomputes such a field keeps
     * its type, also for the records which don't carry it and after a restore.
     */
    @Nullable
    public DataField knownField(
            @Nullable String databaseName, @Nullable String tableName, String name) {
        Map<String, DataField> known = inputFields().get(new TableKey(databaseName, tableName));
        return known == null ? null : known.get(toLowerCaseIfNeed(name, caseSensitive));
    }

    /** The fields known for every table, used to recover the resolution after a restart. */
    public List<TableFields> snapshot() {
        List<TableFields> tables = new ArrayList<>();
        for (Map.Entry<TableKey, LinkedHashMap<String, DataField>> entry :
                inputFields().entrySet()) {
            tables.add(
                    new TableFields(
                            entry.getKey().database,
                            entry.getKey().table,
                            new ArrayList<>(entry.getValue().values())));
        }
        return tables;
    }

    /** Restores the fields known for the tables resolved before a restart or on another subtask. */
    public void restore(List<TableFields> tables) {
        for (TableFields table : tables) {
            registerFields(new TableKey(table.database(), table.table()), table.fields());
        }
    }

    private List<DataField> registerFields(TableKey key, List<DataField> fields) {
        Map<String, DataField> known =
                inputFields().computeIfAbsent(key, k -> new LinkedHashMap<>());
        for (DataField field : fields) {
            // The known fields use the case policy of the resolution: an insensitive catalog
            // treats NUM and num as one field, and the latest record defines its type.
            known.put(toLowerCaseIfNeed(field.name(), caseSensitive), field);
        }
        return new ArrayList<>(known.values());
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

    private Map<TableKey, LinkedHashMap<String, DataField>> inputFields() {
        if (inputFieldsByTable == null) {
            inputFieldsByTable = new HashMap<>();
        }
        return inputFieldsByTable;
    }

    private Map<TableKey, ResolvedColumns> resolved() {
        if (resolvedByTable == null) {
            resolvedByTable = new HashMap<>();
        }
        return resolvedByTable;
    }

    /** The columns resolved for a table together with the fields they were resolved from. */
    private static class ResolvedColumns implements Serializable {

        private static final long serialVersionUID = 1L;

        private final List<DataField> fields;
        private final List<ComputedColumn> columns;

        private ResolvedColumns(List<DataField> fields, List<ComputedColumn> columns) {
            this.fields = fields;
            this.columns = columns;
        }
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

    /** The fields known for one source table, they are checkpointed to recover a restart. */
    public static class TableFields implements Serializable {

        private static final long serialVersionUID = 1L;

        @Nullable private final String database;
        @Nullable private final String table;
        private final List<DataField> fields;

        public TableFields(
                @Nullable String database, @Nullable String table, List<DataField> fields) {
            this.database = database;
            this.table = table;
            this.fields = new ArrayList<>(fields);
        }

        @Nullable
        public String database() {
            return database;
        }

        @Nullable
        public String table() {
            return table;
        }

        public List<DataField> fields() {
            return fields;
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
