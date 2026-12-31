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
import org.apache.paimon.flink.action.cdc.SynchronizationActionBase;
import org.apache.paimon.flink.action.cdc.TypeMapping;
import org.apache.paimon.flink.sink.cdc.UpdatedDataFieldsProcessFunction;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.utils.LazyField;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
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

    /**
     * Adds the source columns which are missing in the Paimon table, together with the dynamic
     * table options of this job.
     *
     * <p>Every round validates the changes against the schema version it is going to commit on, and
     * commits them only if that version is still the latest one. A concurrent writer which changes
     * the table in between therefore makes this method re-plan instead of committing changes which
     * were validated against an outdated schema.
     *
     * <p>This relies on the schema version identifying the same table, so it only covers concurrent
     * ALTERs of that table: a table which is dropped and created again, or whose newer schema
     * versions are rolled back, reuses version numbers and is not detected. See {@link
     * Catalog#alterTableIfSchemaIdMatches}.
     */
    static FileStoreTable addMissingColumns(
            Catalog catalog,
            Identifier identifier,
            FileStoreTable table,
            Schema expected,
            Schema source,
            Collection<Schema> sourceSchemas,
            boolean caseSensitive,
            Map<String, String> tableConfig)
            throws Catalog.ColumnAlreadyExistException, Catalog.ColumnNotExistException {
        Repair repair =
                new Repair(identifier, expected, source, sourceSchemas, caseSensitive, tableConfig);
        TableSchema previous = table.schema();
        Map<String, DataType> plannedColumns = new HashMap<>();
        for (int attempt = 0; ; attempt++) {
            TableSchema current = table.schema();
            List<SchemaChange> changes = plan(repair, table, previous, plannedColumns);
            if (changes.isEmpty()) {
                return table;
            }
            if (attempt > MAX_RETRIES) {
                throw new IllegalStateException(
                        "Paimon table "
                                + identifier
                                + " kept being changed by concurrent writers while adding missing "
                                + "MySQL columns. Please retry the job.");
            }
            boolean applied;
            try {
                applied = catalog.alterTableIfSchemaIdMatches(identifier, current.id(), changes);
            } catch (Catalog.TableNotExistException e) {
                throw disappeared(identifier, e);
            }
            // The next round compares against the schema this round was planned on, so the set of
            // columns which may still be added can only shrink.
            previous = current;
            table = reload(catalog, identifier);
            if (applied) {
                LOG.info("Added {} MySQL columns to Paimon table {}.", changes.size(), identifier);
                verifyCommitted(repair, current, table, plannedColumns);
                return table;
            }
        }
    }

    private static List<SchemaChange> plan(
            Repair repair,
            FileStoreTable table,
            TableSchema previous,
            Map<String, DataType> plannedColumns) {
        TableSchema current = table.schema();
        validateExistingSchema(repair, previous, current, plannedColumns);
        List<SchemaChange> changes =
                new ArrayList<>(columnChanges(repair, current, plannedColumns));
        // Column additions are validated on their own: a failure means the source and the target
        // schemas are incompatible, which the caller is allowed to skip.
        validateCompatibility(applyColumns(repair, table, changes), repair.expected);

        Map<String, String> dynamicOptions =
                SynchronizationActionBase.dynamicOptionsToAlter(
                        repair.tableConfig, table.options());
        if (dynamicOptions.isEmpty()) {
            return changes;
        }
        dynamicOptions.forEach((key, value) -> changes.add(SchemaChange.setOption(key, value)));
        // Dynamic options are user configuration: a failure must fail the job instead of being
        // reported as an incompatible table which may be skipped.
        checkApplicable(repair, table, changes);
        return changes;
    }

    /**
     * Checks which must hold both when planning a round and after the committed table was reloaded,
     * so that a check added later cannot be applied to only one of the two.
     */
    private static void validateExistingSchema(
            Repair repair,
            TableSchema previous,
            TableSchema current,
            Map<String, DataType> plannedColumns) {
        // A source column which was there in the previous round must not be resurrected after a
        // concurrent writer dropped or replaced it.
        validateNoConcurrentRemoval(repair, previous, current);
        validateConcurrentlyAddedColumns(current, plannedColumns);
        validateKeys(current, repair.expected, repair.tableConfig, repair.caseSensitive);
    }

    /**
     * An existing table keeps its own keys. Adding columns must not silently change which columns
     * identify a row or assign a bucket, otherwise rows which are distinct in MySQL could overwrite
     * each other in the Paimon table. Keys which are not configured for this job keep the table's
     * own definition.
     */
    private static void validateKeys(
            TableSchema target,
            Schema expected,
            Map<String, String> tableConfig,
            boolean caseSensitive) {
        checkSameKeys("primary keys", expected.primaryKeys(), target.primaryKeys(), caseSensitive);
        checkSameKeys(
                "partition keys", expected.partitionKeys(), target.partitionKeys(), caseSensitive);

        String bucketKey = tableConfig.get(CoreOptions.BUCKET_KEY.key());
        if (bucketKey == null) {
            return;
        }
        // Bucket keys decide which bucket a row lands in, so their order matters as well.
        List<String> wanted =
                listCaseConvert(
                        Arrays.stream(bucketKey.split(","))
                                .map(String::trim)
                                .filter(key -> !key.isEmpty())
                                .collect(Collectors.toList()),
                        caseSensitive);
        List<String> existing = listCaseConvert(target.bucketKeys(), caseSensitive);
        if (!wanted.equals(existing)) {
            throw new IncompatibleSchemaException(
                    String.format(
                            "Expected bucket keys %s, but the Paimon table uses %s. Adding missing "
                                    + "columns would keep the table's own keys.",
                            wanted, existing));
        }
    }

    private static void checkSameKeys(
            String kind, List<String> expected, List<String> actual, boolean caseSensitive) {
        if (expected.isEmpty()) {
            return;
        }
        List<String> wanted = listCaseConvert(expected, caseSensitive);
        List<String> existing = listCaseConvert(actual, caseSensitive);
        if (wanted.size() != existing.size() || !existing.containsAll(wanted)) {
            throw new IncompatibleSchemaException(
                    String.format(
                            "Expected %s %s, but the Paimon table uses %s. Adding missing columns "
                                    + "would keep the table's own keys.",
                            kind, wanted, existing));
        }
    }

    private static void validateNoConcurrentRemoval(
            Repair repair, TableSchema previous, TableSchema current) {
        Set<String> sourceNames =
                repair.expected.fields().stream()
                        .map(field -> toLowerCaseIfNeed(field.name(), repair.caseSensitive))
                        .collect(Collectors.toSet());
        Map<String, DataField> currentFields = current.nameToFieldMap();
        for (DataField field : previous.fields()) {
            // A column which only exists in the Paimon table is not this repair's concern: another
            // writer may drop it while the columns the source needs can still be added.
            if (!sourceNames.contains(toLowerCaseIfNeed(field.name(), repair.caseSensitive))) {
                continue;
            }
            DataField now = currentFields.get(field.name());
            if (now == null) {
                throw new IncompatibleSchemaException(
                        "Column '"
                                + field.name()
                                + "' was removed by a concurrent writer while adding missing "
                                + "columns.");
            }
            if (now.id() != field.id()) {
                throw new IncompatibleSchemaException(
                        "Column '"
                                + field.name()
                                + "' was replaced by a concurrent writer while adding missing "
                                + "columns.");
            }
        }
    }

    /**
     * Primary keys of the source tables which are merged into one Paimon table. Merging shards with
     * different primary keys drops the keys from the merged schema, so the columns which identify a
     * row in any shard have to be tracked separately: they must never be added as ordinary columns.
     */
    static Set<String> sourcePrimaryKeys(Collection<Schema> sourceSchemas, boolean caseSensitive) {
        return sourceSchemas.stream()
                .flatMap(schema -> schema.primaryKeys().stream())
                .map(key -> toLowerCaseIfNeed(key, caseSensitive))
                .collect(Collectors.toSet());
    }

    /**
     * Startup schema evolution validates the source tables of one target table, so two source
     * groups must not map to the same target: the second group would find the columns the first one
     * added and skip the checks which guard them. Shards which are merged by name stay one group.
     */
    static void checkUniqueTarget(Set<Identifier> targets, Identifier identifier) {
        if (!targets.add(identifier)) {
            throw new IllegalArgumentException(
                    "Multiple source table groups map to the same target table "
                            + identifier
                            + ". Startup schema evolution does not support this mapping.");
        }
    }

    private static List<SchemaChange> columnChanges(
            Repair repair, TableSchema target, Map<String, DataType> plannedColumns) {
        Set<String> sourceNames =
                repair.source.fields().stream()
                        .map(field -> toLowerCaseIfNeed(field.name(), repair.caseSensitive))
                        .collect(Collectors.toSet());
        Set<String> keyNames =
                new HashSet<>(sourcePrimaryKeys(repair.sourceSchemas, repair.caseSensitive));
        keyNames.addAll(listCaseConvert(repair.source.primaryKeys(), repair.caseSensitive));
        keyNames.addAll(listCaseConvert(repair.expected.primaryKeys(), repair.caseSensitive));
        keyNames.addAll(listCaseConvert(repair.expected.partitionKeys(), repair.caseSensitive));
        // validateKeys already checked a configured bucket key against the table's own one.
        keyNames.addAll(listCaseConvert(target.bucketKeys(), repair.caseSensitive));
        Map<String, DataField> targetFields = target.nameToFieldMap();
        List<SchemaChange> changes = new ArrayList<>();
        for (DataField field : repair.expected.fields()) {
            if (targetFields.containsKey(field.name())) {
                continue;
            }
            if (!sourceNames.contains(field.name()) || keyNames.contains(field.name())) {
                throw new IncompatibleSchemaException(
                        "Cannot automatically add key or generated field '" + field.name() + "'.");
            }
            plannedColumns.put(field.name(), validateAndResolveSourceType(repair, field));
            changes.add(
                    SchemaChange.addColumn(
                            field.name(), field.type().copy(true), columnComment(field)));
        }
        return changes;
    }

    /**
     * Validates that the column this repair is about to add can hold the values of every source
     * shard, and resolves the type of those values: the merged type, nullable unless every shard
     * has the column and none of them allows NULL. Merging shards may keep a type which is not safe
     * for all of them (DECIMAL(10, 2) merged into DECIMAL(11, 4) loses an integer digit, and
     * overflowing values are silently turned into NULL), and it can drop nullability.
     */
    private static DataType validateAndResolveSourceType(Repair repair, DataField field) {
        if (repair.sourceSchemas.isEmpty()) {
            return field.type();
        }
        DataType addedType = field.type().copy(true);
        boolean nullable = false;
        for (Schema shard : repair.sourceSchemas) {
            DataField source = findField(shard, field.name(), repair.caseSensitive);
            if (source == null) {
                // A shard which does not have the column at all writes NULL for it.
                nullable = true;
                continue;
            }
            if (!canHold(source.type(), addedType)) {
                throw new IncompatibleSchemaException(
                        String.format(
                                "Cannot add column '%s' as %s: a source shard has type %s, whose"
                                        + " values it cannot hold. Please specify a safe type.",
                                field.name(), addedType, source.type()));
            }
            nullable |= source.type().isNullable();
        }
        return field.type().copy(nullable);
    }

    @Nullable
    private static DataField findField(Schema schema, String name, boolean caseSensitive) {
        for (DataField field : schema.fields()) {
            if (toLowerCaseIfNeed(field.name(), caseSensitive)
                    .equals(toLowerCaseIfNeed(name, caseSensitive))) {
                return field;
            }
        }
        return null;
    }

    private static boolean canHold(DataType valueType, DataType columnType) {
        // canConvert only compares type widths, but a null value cannot be written to a non-null
        // column at all.
        if (valueType.isNullable() && !columnType.isNullable()) {
            return false;
        }
        if (valueType instanceof DecimalType && columnType instanceof DecimalType) {
            DecimalType from = (DecimalType) valueType;
            DecimalType to = (DecimalType) columnType;
            return to.getScale() >= from.getScale()
                    && to.getPrecision() - to.getScale() >= from.getPrecision() - from.getScale();
        }
        return UpdatedDataFieldsProcessFunction.canConvert(
                        valueType, columnType, TypeMapping.defaultMapping())
                == UpdatedDataFieldsProcessFunction.ConvertAction.CONVERT;
    }

    /**
     * A column this repair planned to add may have been added by another writer with a type which
     * cannot hold the planned values. The usual compatibility check is bidirectional and accepts
     * such a column, so the planned columns are checked one way.
     */
    private static void validateConcurrentlyAddedColumns(
            TableSchema current, Map<String, DataType> plannedColumns) {
        Map<String, DataField> currentFields = current.nameToFieldMap();
        for (Map.Entry<String, DataType> planned : plannedColumns.entrySet()) {
            DataField existing = currentFields.get(planned.getKey());
            if (existing != null && !canHold(planned.getValue(), existing.type())) {
                throw new IncompatibleSchemaException(
                        String.format(
                                "Column '%s' was added by another writer as %s, which cannot hold "
                                        + "the planned type %s.",
                                planned.getKey(), existing.type(), planned.getValue()));
            }
        }
    }

    private static void validateCompatibility(TableSchema target, Schema expected) {
        if (!schemaCompatible(target, expected.fields())) {
            throw new IncompatibleSchemaException(
                    "Existing columns must be compatible before adding missing columns.");
        }
    }

    /**
     * Re-checks the table which was reloaded after this repair committed. Another writer may have
     * changed it in between, and this task already modified the metadata, so a failure here must
     * not be reported as an incompatible table which the caller may skip.
     */
    private static void verifyCommitted(
            Repair repair,
            TableSchema committedOn,
            FileStoreTable table,
            Map<String, DataType> plannedColumns) {
        try {
            validateExistingSchema(repair, committedOn, table.schema(), plannedColumns);
            validateCompatibility(table.schema(), repair.expected);
        } catch (IncompatibleSchemaException e) {
            throw new IllegalStateException(
                    "Paimon table "
                            + repair.identifier
                            + " was changed by a concurrent writer right after the missing MySQL "
                            + "columns were added. Please retry the job.",
                    e);
        }
    }

    /**
     * Applies the column additions in memory. A failure means the source and the target schemas are
     * incompatible, which the caller is allowed to skip.
     */
    private static TableSchema applyColumns(
            Repair repair, FileStoreTable table, List<SchemaChange> columns) {
        if (columns.isEmpty()) {
            return table.schema();
        }
        try {
            return generateTableSchema(repair, table, columns);
        } catch (IllegalArgumentException
                | IllegalStateException
                | UnsupportedOperationException
                | Catalog.ColumnAlreadyExistException
                | Catalog.ColumnNotExistException e) {
            throw new IncompatibleSchemaException(e.getMessage(), e);
        }
    }

    /**
     * Applies all changes in memory. The column additions are already validated above, so a failure
     * here comes from the dynamic options and must fail the job instead of being reported as an
     * incompatible table.
     */
    private static void checkApplicable(
            Repair repair, FileStoreTable table, List<SchemaChange> changes) {
        try {
            generateTableSchema(repair, table, changes);
        } catch (Catalog.ColumnAlreadyExistException | Catalog.ColumnNotExistException e) {
            throw new RuntimeException(e);
        }
    }

    private static TableSchema generateTableSchema(
            Repair repair, FileStoreTable table, List<SchemaChange> changes)
            throws Catalog.ColumnAlreadyExistException, Catalog.ColumnNotExistException {
        return SchemaManager.generateTableSchema(
                table.schema(),
                changes,
                new LazyField<>(() -> table.snapshotManager().latestSnapshot() != null),
                new LazyField<>(() -> repair.identifier));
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

    /** Inputs of one startup repair which do not change between rounds. */
    private static final class Repair {

        private final Identifier identifier;
        private final Schema expected;
        private final Schema source;
        private final Collection<Schema> sourceSchemas;
        private final boolean caseSensitive;
        private final Map<String, String> tableConfig;

        private Repair(
                Identifier identifier,
                Schema expected,
                Schema source,
                Collection<Schema> sourceSchemas,
                boolean caseSensitive,
                Map<String, String> tableConfig) {
            this.identifier = identifier;
            this.expected = expected;
            this.source = source;
            this.sourceSchemas = sourceSchemas;
            this.caseSensitive = caseSensitive;
            this.tableConfig = tableConfig;
        }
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
