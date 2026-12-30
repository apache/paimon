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

package org.apache.paimon.schema;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.casting.CastExecutors;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.options.VectorIndexOptions;
import org.apache.paimon.schema.ColumnDirectiveUtils.ConvertedColumn;
import org.apache.paimon.schema.SchemaChange.AddColumn;
import org.apache.paimon.schema.SchemaChange.DropColumn;
import org.apache.paimon.schema.SchemaChange.RemoveOption;
import org.apache.paimon.schema.SchemaChange.RenameColumn;
import org.apache.paimon.schema.SchemaChange.SetOption;
import org.apache.paimon.schema.SchemaChange.UpdateColumnComment;
import org.apache.paimon.schema.SchemaChange.UpdateColumnDefaultValue;
import org.apache.paimon.schema.SchemaChange.UpdateColumnNullability;
import org.apache.paimon.schema.SchemaChange.UpdateColumnPosition;
import org.apache.paimon.schema.SchemaChange.UpdateColumnType;
import org.apache.paimon.schema.SchemaChange.UpdateComment;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeCasts;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.ReassignFieldId;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.LazyField;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.StringUtils;

import org.apache.paimon.shade.guava30.com.google.common.collect.FluentIterable;
import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableList;
import org.apache.paimon.shade.guava30.com.google.common.collect.Iterables;
import org.apache.paimon.shade.guava30.com.google.common.collect.Maps;
import org.apache.paimon.shade.guava30.com.google.common.collect.Streams;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.AGG_FUNCTION;
import static org.apache.paimon.CoreOptions.BUCKET_KEY;
import static org.apache.paimon.CoreOptions.CHANGELOG_PRODUCER_ROW_DEDUPLICATE_IGNORE_FIELDS;
import static org.apache.paimon.CoreOptions.CLUSTERING_COLUMNS;
import static org.apache.paimon.CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY;
import static org.apache.paimon.CoreOptions.DELETION_VECTORS_ENABLED;
import static org.apache.paimon.CoreOptions.DELETION_VECTORS_MODIFIABLE;
import static org.apache.paimon.CoreOptions.DISTINCT;
import static org.apache.paimon.CoreOptions.FIELDS_PREFIX;
import static org.apache.paimon.CoreOptions.FIELDS_SEPARATOR;
import static org.apache.paimon.CoreOptions.IGNORE_DELETE;
import static org.apache.paimon.CoreOptions.IGNORE_RETRACT;
import static org.apache.paimon.CoreOptions.IGNORE_UPDATE_BEFORE;
import static org.apache.paimon.CoreOptions.LIST_AGG_DELIMITER;
import static org.apache.paimon.CoreOptions.MAP_SHARED_SHREDDING_COLUMN_PLACEMENT_POLICY;
import static org.apache.paimon.CoreOptions.MAP_SHARED_SHREDDING_MAX_COLUMNS;
import static org.apache.paimon.CoreOptions.MAP_STORAGE_LAYOUT;
import static org.apache.paimon.CoreOptions.MERGE_MAP_OVERWRITE_ON_EQUAL_TS;
import static org.apache.paimon.CoreOptions.MERGE_MAP_TS_FIELD;
import static org.apache.paimon.CoreOptions.NESTED_KEY;
import static org.apache.paimon.CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE;
import static org.apache.paimon.CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP;
import static org.apache.paimon.CoreOptions.PK_CLUSTERING_OVERRIDE;
import static org.apache.paimon.CoreOptions.PRODUCT_FAIL_ON_OVERFLOW;
import static org.apache.paimon.CoreOptions.SEQUENCE_FIELD;
import static org.apache.paimon.CoreOptions.SUM_FAIL_ON_OVERFLOW;
import static org.apache.paimon.catalog.AbstractCatalog.DB_SUFFIX;
import static org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH;
import static org.apache.paimon.catalog.Identifier.UNKNOWN_DATABASE;
import static org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction.SEQUENCE_GROUP;
import static org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction.SEQUENCE_GROUP_SORT_ORDER;
import static org.apache.paimon.schema.ColumnDirectiveUtils.applyAddColumnDirective;
import static org.apache.paimon.schema.ColumnDirectiveUtils.parseAddColumnComment;
import static org.apache.paimon.types.BlobType.isBlobFileField;
import static org.apache.paimon.utils.DefaultValueUtils.validateDefaultValue;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Utilities shared by schema manager implementations. */
final class SchemaManagerUtils {

    private SchemaManagerUtils() {}

    static TableSchema generateTableSchema(
            TableSchema oldTableSchema,
            List<SchemaChange> changes,
            LazyField<Boolean> hasSnapshots,
            LazyField<Identifier> lazyIdentifier)
            throws Catalog.ColumnAlreadyExistException, Catalog.ColumnNotExistException {
        Map<String, String> oldOptions = new HashMap<>(oldTableSchema.options());
        Map<String, String> newOptions = new HashMap<>(oldTableSchema.options());

        // A name can be reused in one ALTER, so apply stats mode changes in order.
        Set<String> renamedStatsKeys = new HashSet<>();
        for (RenameColumn rename : Iterables.filter(changes, RenameColumn.class)) {
            if (rename.fieldNames().length == 1) {
                renamedStatsKeys.add(statsModeKey(rename.fieldNames()[0]));
                renamedStatsKeys.add(statsModeKey(rename.newName()));
            }
        }
        Map<String, String> statsModeSources = new HashMap<>();

        boolean disableNullToNotNull =
                Boolean.parseBoolean(
                        oldOptions.getOrDefault(
                                CoreOptions.DISABLE_ALTER_COLUMN_NULL_TO_NOT_NULL.key(),
                                CoreOptions.DISABLE_ALTER_COLUMN_NULL_TO_NOT_NULL
                                        .defaultValue()
                                        .toString()));

        boolean disableExplicitTypeCasting =
                Boolean.parseBoolean(
                        oldOptions.getOrDefault(
                                CoreOptions.DISABLE_EXPLICIT_TYPE_CASTING.key(),
                                CoreOptions.DISABLE_EXPLICIT_TYPE_CASTING
                                        .defaultValue()
                                        .toString()));

        boolean addColumnBeforePartition =
                Boolean.parseBoolean(
                        oldOptions.getOrDefault(
                                CoreOptions.ADD_COLUMN_BEFORE_PARTITION.key(),
                                CoreOptions.ADD_COLUMN_BEFORE_PARTITION.defaultValue().toString()));
        List<String> partitionKeys = oldTableSchema.partitionKeys();

        List<DataField> newFields = new ArrayList<>(oldTableSchema.fields());
        AtomicInteger highestFieldId = new AtomicInteger(oldTableSchema.highestFieldId());
        String newComment = oldTableSchema.comment();
        List<String> newPrimaryKeys = oldTableSchema.primaryKeys();
        for (SchemaChange change : changes) {
            if (change instanceof SetOption) {
                SetOption setOption = (SetOption) change;
                String oldValue = oldOptions.get(setOption.key());
                String newValue = setOption.value();
                boolean unchanged =
                        Objects.equals(oldValue, newValue)
                                || isUnchangedNormalizedKey(
                                        setOption.key(), oldValue, newValue, oldTableSchema);
                // reject 'type' even without snapshots: format tables hold data but
                // create no snapshots, so the snapshot check would not catch them
                if (!unchanged && CoreOptions.TYPE.key().equals(setOption.key())) {
                    throw new UnsupportedOperationException("Change 'type' is not supported yet.");
                }
                // reject even without snapshots: field ids are assigned once at creation,
                // so changing the value later only makes the option lie about the schema
                // (restating the effective value, e.g. an explicit default, stays allowed)
                if (CoreOptions.FIELD_ID_ONE_BASED.key().equals(setOption.key())
                        && fieldIdOneBasedValue(oldValue) != fieldIdOneBasedValue(newValue)) {
                    throw new UnsupportedOperationException(
                            "Change '"
                                    + CoreOptions.FIELD_ID_ONE_BASED.key()
                                    + "' is not supported.");
                }
                if (hasSnapshots.get() && !unchanged) {
                    checkAlterTableOption(oldOptions, setOption.key(), oldValue, newValue);
                }
                // an earlier rename may have changed these options, so set an equal value again
                if (!unchanged
                        || renamedStatsKeys.contains(setOption.key())
                        || CHANGELOG_PRODUCER_ROW_DEDUPLICATE_IGNORE_FIELDS
                                .key()
                                .equals(setOption.key())) {
                    newOptions.put(setOption.key(), setOption.value());
                    statsModeSources.remove(setOption.key());
                }
            } else if (change instanceof RemoveOption) {
                RemoveOption removeOption = (RemoveOption) change;
                if (CoreOptions.TYPE.key().equals(removeOption.key())) {
                    throw new UnsupportedOperationException("Change 'type' is not supported yet.");
                }
                if (CoreOptions.FIELD_ID_ONE_BASED.key().equals(removeOption.key())
                        && fieldIdOneBasedValue(oldOptions.get(removeOption.key()))) {
                    // removing the option while it is true changes the effective value
                    throw new UnsupportedOperationException(
                            "Change '"
                                    + CoreOptions.FIELD_ID_ONE_BASED.key()
                                    + "' is not supported.");
                }
                if (hasSnapshots.get()) {
                    checkResetTableOption(oldOptions, removeOption.key());
                }
                String key = removeOption.key();
                newOptions.remove(key);
                statsModeSources.remove(key);
                // A reset can still refer to the old name, unless another column now owns it.
                if (statsModeSources.containsValue(key)
                        && newFields.stream().noneMatch(f -> statsModeKey(f.name()).equals(key))) {
                    for (Map.Entry<String, String> entry : statsModeSources.entrySet()) {
                        if (entry.getValue().equals(key)) {
                            newOptions.remove(entry.getKey());
                        }
                    }
                }
            } else if (change instanceof UpdateComment) {
                UpdateComment updateComment = (UpdateComment) change;
                newComment = updateComment.comment();
            } else if (change instanceof AddColumn) {
                AddColumn addColumn = (AddColumn) change;
                SchemaChange.Move move = addColumn.move();
                Preconditions.checkArgument(
                        addColumn.dataType().isNullable(),
                        "Column %s cannot specify NOT NULL in the %s table.",
                        String.join(".", addColumn.fieldNames()),
                        lazyIdentifier.get().getFullName());

                ConvertedColumn converted =
                        applyAddColumnDirective(
                                addColumn.description(),
                                addColumn.fieldNames()[0],
                                addColumn.dataType(),
                                newOptions);
                DataType requestedDataType = addColumn.dataType();
                String effectiveComment = addColumn.description();
                if (converted != null) {
                    Preconditions.checkArgument(
                            addColumn.fieldNames().length == 1,
                            "Comment directive cannot be used on a nested column %s.",
                            String.join(".", addColumn.fieldNames()));
                    requestedDataType = converted.type();
                    effectiveComment = converted.comment();
                }

                int id = highestFieldId.incrementAndGet();
                DataType dataType = ReassignFieldId.reassign(requestedDataType, highestFieldId);
                String storedComment = effectiveComment;
                new NestedColumnModifier(addColumn.fieldNames(), lazyIdentifier) {
                    @Override
                    protected void updateLastColumn(
                            int depth, List<DataField> newFields, String fieldName)
                            throws Catalog.ColumnAlreadyExistException,
                                    Catalog.ColumnNotExistException {
                        assertColumnNotExists(newFields, fieldName, lazyIdentifier);

                        DataField dataField = new DataField(id, fieldName, dataType, storedComment);

                        // key: name ; value : index
                        Map<String, Integer> map = new HashMap<>();
                        for (int i = 0; i < newFields.size(); i++) {
                            map.put(newFields.get(i).name(), i);
                        }

                        if (null != move) {
                            if (move.type().equals(SchemaChange.Move.MoveType.FIRST)) {
                                newFields.add(0, dataField);
                            } else if (move.type().equals(SchemaChange.Move.MoveType.AFTER)) {
                                if (map.containsKey(move.referenceFieldName())) {
                                    int fieldIndex = map.get(move.referenceFieldName());
                                    newFields.add(fieldIndex + 1, dataField);
                                } else {
                                    throw new Catalog.ColumnNotExistException(
                                            lazyIdentifier.get(), move.referenceFieldName());
                                }
                            } else if (move.type().equals(SchemaChange.Move.MoveType.BEFORE)) {
                                if (map.containsKey(move.referenceFieldName())) {
                                    int fieldIndex = map.get(move.referenceFieldName());
                                    newFields.add(fieldIndex, dataField);
                                } else {
                                    throw new Catalog.ColumnNotExistException(
                                            lazyIdentifier.get(), move.referenceFieldName());
                                }
                            } else if (move.type().equals(SchemaChange.Move.MoveType.LAST)) {
                                newFields.add(dataField);
                            } else {
                                throw new UnsupportedOperationException(
                                        "Unsupported move type: " + move.type());
                            }
                        } else if (addColumnBeforePartition
                                && !partitionKeys.isEmpty()
                                && addColumn.fieldNames().length == 1) {
                            int insertIndex = newFields.size();
                            for (int i = 0; i < newFields.size(); i++) {
                                if (partitionKeys.contains(newFields.get(i).name())) {
                                    insertIndex = i;
                                    break;
                                }
                            }
                            newFields.add(insertIndex, dataField);
                        } else {
                            newFields.add(dataField);
                        }
                    }
                }.updateIntermediateColumn(newFields, 0);
            } else if (change instanceof RenameColumn) {
                RenameColumn rename = (RenameColumn) change;
                assertNotUpdatingPartitionKeys(oldTableSchema, rename.fieldNames(), "rename");
                assertNotUpdatingPrimaryKeyIndexColumn(
                        oldTableSchema, rename.fieldNames(), "rename");
                assertNotRenamingBlobColumn(newFields, rename.fieldNames());
                new NestedColumnModifier(rename.fieldNames(), lazyIdentifier) {
                    @Override
                    protected void updateLastColumn(
                            int depth, List<DataField> newFields, String fieldName)
                            throws Catalog.ColumnNotExistException,
                                    Catalog.ColumnAlreadyExistException {
                        assertColumnExists(newFields, fieldName, lazyIdentifier);
                        assertColumnNotExists(newFields, rename.newName(), lazyIdentifier);
                        for (int i = 0; i < newFields.size(); i++) {
                            DataField field = newFields.get(i);
                            if (!field.name().equals(fieldName)) {
                                continue;
                            }

                            DataField newField =
                                    new DataField(
                                            field.id(),
                                            rename.newName(),
                                            field.type(),
                                            field.description(),
                                            field.defaultValue(),
                                            field.generationExpression());
                            newFields.set(i, newField);
                            if (rename.fieldNames().length == 1) {
                                moveStatsMode(rename, newOptions, statsModeSources);
                            }
                            return;
                        }
                    }
                }.updateIntermediateColumn(newFields, 0);
                applyRenameToRowDeduplicateIgnoreFields(newOptions, rename);
            } else if (change instanceof DropColumn) {
                DropColumn drop = (DropColumn) change;
                dropColumnValidation(oldTableSchema, drop);
                if (drop.fieldNames().length == 1) {
                    String dropName = drop.fieldNames()[0];
                    String key = statsModeKey(dropName);
                    if (renamedStatsKeys.contains(key)) {
                        newOptions.remove(key);
                        statsModeSources.remove(key);
                    }
                    newFields.stream()
                            .filter(f -> f.name().equals(dropName))
                            .findFirst()
                            .ifPresent(
                                    f ->
                                            ColumnDirectiveUtils.removeDroppedDirectiveOptions(
                                                    dropName, f.type(), newOptions));
                }
                new NestedColumnModifier(drop.fieldNames(), lazyIdentifier) {
                    @Override
                    protected void updateLastColumn(
                            int depth, List<DataField> newFields, String fieldName)
                            throws Catalog.ColumnNotExistException {
                        assertColumnExists(newFields, fieldName, lazyIdentifier);
                        newFields.removeIf(f -> f.name().equals(fieldName));
                        if (newFields.isEmpty()) {
                            throw new IllegalArgumentException("Cannot drop all fields in table");
                        }
                    }
                }.updateIntermediateColumn(newFields, 0);
            } else if (change instanceof UpdateColumnType) {
                UpdateColumnType update = (UpdateColumnType) change;
                assertNotUpdatingPartitionKeys(oldTableSchema, update.fieldNames(), "update");
                assertNotUpdatingPrimaryKeys(oldTableSchema, update.fieldNames(), "update");
                assertNotUpdatingPrimaryKeyIndexColumn(
                        oldTableSchema, update.fieldNames(), "update type of");
                assertNotChangingBlobColumnType(
                        newFields, update.fieldNames(), update.newDataType());
                updateNestedColumn(
                        newFields,
                        update.fieldNames(),
                        (field, depth) -> {
                            // find the dataType at depth and update the type for it
                            DataType sourceRootType =
                                    getRootType(field.type(), depth, update.fieldNames().length);
                            DataType targetRootType = update.newDataType();
                            if (update.keepNullability()) {
                                targetRootType = targetRootType.copy(sourceRootType.isNullable());
                            } else {
                                assertNullabilityChange(
                                        sourceRootType.isNullable(),
                                        targetRootType.isNullable(),
                                        StringUtils.join(Arrays.asList(update.fieldNames()), "."),
                                        disableNullToNotNull);
                            }
                            checkState(
                                    DataTypeCasts.supportsCast(
                                                    sourceRootType,
                                                    targetRootType,
                                                    !disableExplicitTypeCasting)
                                            && CastExecutors.resolve(sourceRootType, targetRootType)
                                                    != null,
                                    String.format(
                                            "Column type %s[%s] cannot be converted to %s without losing information.",
                                            field.name(), sourceRootType, targetRootType));
                            DataType newFieldType =
                                    getArrayMapTypeWithTargetTypeRoot(
                                            field.type(),
                                            targetRootType,
                                            depth,
                                            update.fieldNames().length);
                            validateDefaultValue(newFieldType, field.defaultValue());
                            return new DataField(
                                    field.id(),
                                    field.name(),
                                    newFieldType,
                                    field.description(),
                                    field.defaultValue(),
                                    field.generationExpression());
                        },
                        lazyIdentifier);
            } else if (change instanceof UpdateColumnNullability) {
                UpdateColumnNullability update = (UpdateColumnNullability) change;
                if (update.newNullability()) {
                    assertNotUpdatingPrimaryKeys(
                            oldTableSchema, update.fieldNames(), "change nullability of");
                }
                updateNestedColumn(
                        newFields,
                        update.fieldNames(),
                        (field, depth) -> {
                            // find the DataType at depth and update that DataTypes nullability
                            DataType sourceRootType =
                                    getRootType(field.type(), depth, update.fieldNames().length);
                            assertNullabilityChange(
                                    sourceRootType.isNullable(),
                                    update.newNullability(),
                                    StringUtils.join(Arrays.asList(update.fieldNames()), "."),
                                    disableNullToNotNull);
                            sourceRootType = sourceRootType.copy(update.newNullability());
                            return new DataField(
                                    field.id(),
                                    field.name(),
                                    getArrayMapTypeWithTargetTypeRoot(
                                            field.type(),
                                            sourceRootType,
                                            depth,
                                            update.fieldNames().length),
                                    field.description(),
                                    field.defaultValue(),
                                    field.generationExpression());
                        },
                        lazyIdentifier);
            } else if (change instanceof UpdateColumnComment) {
                UpdateColumnComment update = (UpdateColumnComment) change;
                Preconditions.checkArgument(
                        parseAddColumnComment(update.newDescription()) == null,
                        "Should not alter existing field's type through column directives: %s",
                        update.newDescription());

                updateNestedColumn(
                        newFields,
                        update.fieldNames(),
                        (field, depth) ->
                                new DataField(
                                        field.id(),
                                        field.name(),
                                        field.type(),
                                        update.newDescription(),
                                        field.defaultValue(),
                                        field.generationExpression()),
                        lazyIdentifier);
            } else if (change instanceof UpdateColumnPosition) {
                UpdateColumnPosition update = (UpdateColumnPosition) change;
                SchemaChange.Move move = update.move();
                applyMove(newFields, move);
            } else if (change instanceof UpdateColumnDefaultValue) {
                UpdateColumnDefaultValue update = (UpdateColumnDefaultValue) change;
                updateNestedColumn(
                        newFields,
                        update.fieldNames(),
                        (field, depth) -> {
                            validateDefaultValue(field.type(), update.newDefaultValue());
                            return new DataField(
                                    field.id(),
                                    field.name(),
                                    field.type(),
                                    field.description(),
                                    update.newDefaultValue(),
                                    field.generationExpression());
                        },
                        lazyIdentifier);
            } else if (change instanceof SchemaChange.DropPrimaryKey) {
                if (hasSnapshots.get()) {
                    throw new UnsupportedOperationException(
                            "Cannot drop primary keys on a non-empty table.");
                }
                newPrimaryKeys = Collections.emptyList();
            } else {
                throw new UnsupportedOperationException("Unsupported change: " + change.getClass());
            }
        }

        // We change TableSchema to Schema, because we want to deal with primary-key and
        // partition in options.
        Schema newSchema =
                new Schema(
                        newFields,
                        oldTableSchema.partitionKeys(),
                        applyNotNestedColumnRename(
                                newPrimaryKeys, Iterables.filter(changes, RenameColumn.class)),
                        applyRenameColumnsToOptions(newOptions, changes),
                        newComment);

        TableSchema newTableSchema =
                new TableSchema(
                        oldTableSchema.id() + 1,
                        newSchema.fields(),
                        highestFieldId.get(),
                        newSchema.partitionKeys(),
                        newSchema.primaryKeys(),
                        applyRenameColumnToSequenceGroupDeleteOption(newSchema, changes),
                        newSchema.comment());
        newTableSchema.options().keySet().forEach(CoreOptions::validateSchemaOption);
        String strategy = DATA_FILE_EXTERNAL_PATHS_STRATEGY.key();
        SchemaValidation.validateExternalPathStrategyChange(
                oldOptions.get(strategy), newTableSchema.options().get(strategy));
        SchemaValidation.validateGeneratedColumnEvolution(oldTableSchema, newTableSchema);
        SchemaValidation.validateTableSchema(newTableSchema);
        return newTableSchema;
    }

    private static Map<String, String> applyRenameColumnToSequenceGroupDeleteOption(
            Schema schema, List<SchemaChange> changes) {
        Map<String, String> options = schema.options();
        String key = PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP.key();
        String value = options.get(key);
        // Migrate the row deletion list for a standalone top-level rename only.
        // A batch can reuse the old column name, so the list must move with the sequence-group
        // keys and sort-order options.
        if (value == null
                || changes.size() != 1
                || !(changes.get(0) instanceof RenameColumn)
                || schema.primaryKeys().isEmpty()
                || CoreOptions.fromMap(options).mergeEngine()
                        != CoreOptions.MergeEngine.PARTIAL_UPDATE) {
            return options;
        }

        RenameColumn rename = (RenameColumn) changes.get(0);
        List<String> fields = Arrays.asList(value.split(FIELDS_SEPARATOR));
        if (rename.fieldNames().length == 1 && fields.contains(rename.fieldNames()[0])) {
            List<String> renamedFields =
                    applyNotNestedColumnRename(
                            fields,
                            Collections.singletonMap(rename.fieldNames()[0], rename.newName()));
            String renamedValue = String.join(FIELDS_SEPARATOR, renamedFields);
            // Check that the merge function will parse the same list of fields.
            checkArgument(
                    renamedFields.equals(Arrays.asList(renamedValue.split(FIELDS_SEPARATOR))),
                    "Column '%s' cannot be represented in '%s'.",
                    rename.newName(),
                    key);
            options.put(key, renamedValue);
        }
        return options;
    }

    // gets the rootType at the defined depth
    // ex: ARRAY<MAP<STRING, ARRAY<INT>>>
    // if we want to update ARRAY<INT> -> ARRAY<BIGINT>
    // the maxDepth will be based on updateFieldNames
    // which in the case will be [v, element, value, element],

    // so maxDepth is 4 and return DataType will be INT
    static DataType getRootType(DataType type, int currDepth, int maxDepth) {
        if (currDepth == maxDepth - 1) {
            return type;
        }
        switch (type.getTypeRoot()) {
            case ARRAY:
                return getRootType(((ArrayType) type).getElementType(), currDepth + 1, maxDepth);
            case MAP:
                return getRootType(((MapType) type).getValueType(), currDepth + 1, maxDepth);
            default:
                return type;
        }
    }

    // builds the targetType from source type based on the maxDepth which needs to be updated
    // ex: ARRAY<MAP<STRING, ARRAY<INT>>> -> ARRAY<MAP<STRING, ARRAY<BIGINT>>>
    // here we only need to update type of ARRAY<INT> to ARRAY<BIGINT> and rest of the type
    // remains same. This function achieves this.
    static DataType getArrayMapTypeWithTargetTypeRoot(
            DataType source, DataType target, int currDepth, int maxDepth) {
        if (currDepth == maxDepth - 1) {
            return target;
        }
        switch (source.getTypeRoot()) {
            case ARRAY:
                return new ArrayType(
                        source.isNullable(),
                        getArrayMapTypeWithTargetTypeRoot(
                                ((ArrayType) source).getElementType(),
                                target,
                                currDepth + 1,
                                maxDepth));
            case MAP:
                return new MapType(
                        source.isNullable(),
                        ((MapType) source).getKeyType(),
                        getArrayMapTypeWithTargetTypeRoot(
                                ((MapType) source).getValueType(),
                                target,
                                currDepth + 1,
                                maxDepth));
            default:
                return target;
        }
    }

    static void assertNullabilityChange(
            boolean oldNullability,
            boolean newNullability,
            String fieldName,
            boolean disableNullToNotNull) {
        if (disableNullToNotNull && oldNullability && !newNullability) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Cannot update column type from nullable to non nullable for %s. "
                                    + "You can set table configuration option 'alter-column-null-to-not-null.disabled' = 'false' "
                                    + "to allow converting null columns to not null",
                            fieldName));
        }
    }

    static void applyMove(List<DataField> newFields, SchemaChange.Move move) {
        Map<String, Integer> map = new HashMap<>();
        for (int i = 0; i < newFields.size(); i++) {
            map.put(newFields.get(i).name(), i);
        }

        int fieldIndex = map.getOrDefault(move.fieldName(), -1);
        if (fieldIndex == -1) {
            throw new IllegalArgumentException("Field name not found: " + move.fieldName());
        }

        // Handling FIRST and LAST cases directly since they don't need refIndex
        switch (move.type()) {
            case FIRST:
                checkMoveIndexEqual(move, fieldIndex, 0);
                moveField(newFields, fieldIndex, 0);
                return;
            case LAST:
                checkMoveIndexEqual(move, fieldIndex, newFields.size() - 1);
                moveField(newFields, fieldIndex, newFields.size() - 1);
                return;
        }

        Integer refIndex = map.getOrDefault(move.referenceFieldName(), -1);
        if (refIndex == -1) {
            throw new IllegalArgumentException(
                    "Reference field name not found: " + move.referenceFieldName());
        }

        checkMoveIndexEqual(move, fieldIndex, refIndex);

        // For AFTER and BEFORE, adjust the target index based on current and reference positions
        int targetIndex = refIndex;
        if (move.type() == SchemaChange.Move.MoveType.AFTER && fieldIndex > refIndex) {
            targetIndex++;
        }
        // Ensure adjustments for moving element forwards or backwards
        if (move.type() == SchemaChange.Move.MoveType.BEFORE && fieldIndex < refIndex) {
            targetIndex--;
        }

        if (targetIndex > (newFields.size() - 1)) {
            targetIndex = newFields.size() - 1;
        }

        moveField(newFields, fieldIndex, targetIndex);
    }

    // Utility method to move a field within the list, handling range checks
    private static void moveField(List<DataField> newFields, int fromIndex, int toIndex) {
        if (fromIndex < 0 || fromIndex >= newFields.size() || toIndex < 0) {
            return;
        }
        DataField fieldToMove = newFields.remove(fromIndex);
        newFields.add(toIndex, fieldToMove);
    }

    private static void checkMoveIndexEqual(SchemaChange.Move move, int fieldIndex, int refIndex) {
        if (refIndex == fieldIndex) {
            throw new UnsupportedOperationException(
                    String.format("Cannot move itself for column %s", move.fieldName()));
        }
    }

    private static String statsModeKey(String fieldName) {
        return FIELDS_PREFIX + "." + fieldName + "." + CoreOptions.STATS_MODE_SUFFIX;
    }

    private static void moveStatsMode(
            RenameColumn rename, Map<String, String> options, Map<String, String> sources) {
        String key = statsModeKey(rename.fieldNames()[0]);
        String target = statsModeKey(rename.newName());
        String mode = options.remove(key);
        String source = sources.remove(key);
        if (mode != null && options.putIfAbsent(target, mode) == null) {
            sources.put(target, source == null ? key : source);
        }
    }

    /**
     * Renames the column in the current ignore list. This runs for each rename in order, so that a
     * later SET or RESET of the option in the same schema change takes effect.
     */
    private static void applyRenameToRowDeduplicateIgnoreFields(
            Map<String, String> options, RenameColumn rename) {
        String key = CHANGELOG_PRODUCER_ROW_DEDUPLICATE_IGNORE_FIELDS.key();
        String ignoreFields = options.get(key);
        if (rename.fieldNames().length != 1 || StringUtils.isNullOrWhitespaceOnly(ignoreFields)) {
            return;
        }

        // reading this option splits at commas and trims the names
        List<String> fields =
                Arrays.stream(ignoreFields.split(","))
                        .map(String::trim)
                        .collect(Collectors.toList());
        String oldName = rename.fieldNames()[0];
        String newName = rename.newName();
        if (!fields.contains(oldName)) {
            return;
        }
        if (newName.isEmpty() || newName.contains(",") || !newName.equals(newName.trim())) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Cannot rename column '%s' to '%s', because it is listed in '%s', which "
                                    + "does not support names that are empty, contain a comma, or "
                                    + "start or end with whitespace.",
                            oldName, newName, key));
        }
        Collections.replaceAll(fields, oldName, newName);
        options.put(key, String.join(",", fields));
    }

    static Map<String, String> applyRenameColumnsToOptions(
            Map<String, String> options, Iterable<SchemaChange> changes) {
        Iterable<RenameColumn> renameColumns =
                FluentIterable.from(changes)
                        .filter(RenameColumn.class)
                        .filter(rename -> rename.fieldNames().length == 1);

        if (Iterables.isEmpty(renameColumns)) {
            return options;
        }

        Map<String, String> newOptions = Maps.newHashMap(options);

        Map<String, String> renameMappings =
                Streams.stream(renameColumns)
                        .collect(
                                Collectors.toMap(
                                        rename -> rename.fieldNames()[0], RenameColumn::newName));

        // case 1: the option key is fixed and only value may contain field names

        // bucket key rename
        String bucketKeysStr = options.get(BUCKET_KEY.key());
        if (!StringUtils.isNullOrWhitespaceOnly(bucketKeysStr)) {
            List<String> bucketColumns = Arrays.asList(bucketKeysStr.split(","));
            List<String> newBucketColumns =
                    applyNotNestedColumnRename(bucketColumns, renameMappings);
            newOptions.put(BUCKET_KEY.key(), String.join(",", newBucketColumns));
        }

        // sequence field rename
        String sequenceFieldsStr = options.get(SEQUENCE_FIELD.key());
        if (!StringUtils.isNullOrWhitespaceOnly(sequenceFieldsStr)) {
            List<String> sequenceFields = Arrays.asList(sequenceFieldsStr.split(","));
            List<String> newSequenceFields =
                    applyNotNestedColumnRename(sequenceFields, renameMappings);
            newOptions.put(SEQUENCE_FIELD.key(), String.join(",", newSequenceFields));
        }

        // case 2: the option key is composed of certain fixed prefixes, suffixes, and the field
        // name, while the option value doesn't contain field names.
        List<Function<String, String>> fieldNameToOptionKeys =
                ImmutableList.of(
                        fieldName -> FIELDS_PREFIX + "." + fieldName + "." + AGG_FUNCTION,
                        fieldName -> FIELDS_PREFIX + "." + fieldName + "." + IGNORE_RETRACT,
                        fieldName -> FIELDS_PREFIX + "." + fieldName + "." + SUM_FAIL_ON_OVERFLOW,
                        fieldName ->
                                FIELDS_PREFIX + "." + fieldName + "." + PRODUCT_FAIL_ON_OVERFLOW,
                        fieldName -> FIELDS_PREFIX + "." + fieldName + "." + DISTINCT,
                        fieldName ->
                                FIELDS_PREFIX + "." + fieldName + "." + CoreOptions.COUNT_LIMIT,
                        fieldName ->
                                FIELDS_PREFIX
                                        + "."
                                        + fieldName
                                        + "."
                                        + CoreOptions.NESTED_SEQUENCE_FIELD,
                        fieldName ->
                                FIELDS_PREFIX
                                        + "."
                                        + fieldName
                                        + "."
                                        + CoreOptions.NESTED_KEY_NULL_STRATEGY,
                        fieldName -> FIELDS_PREFIX + "." + fieldName + "." + LIST_AGG_DELIMITER,
                        fieldName -> FIELDS_PREFIX + "." + fieldName + "." + MERGE_MAP_TS_FIELD,
                        fieldName ->
                                FIELDS_PREFIX
                                        + "."
                                        + fieldName
                                        + "."
                                        + MERGE_MAP_OVERWRITE_ON_EQUAL_TS,
                        fieldName -> FIELDS_PREFIX + "." + fieldName + "." + MAP_STORAGE_LAYOUT,
                        fieldName ->
                                FIELDS_PREFIX
                                        + "."
                                        + fieldName
                                        + "."
                                        + MAP_SHARED_SHREDDING_MAX_COLUMNS,
                        fieldName ->
                                FIELDS_PREFIX
                                        + "."
                                        + fieldName
                                        + "."
                                        + MAP_SHARED_SHREDDING_COLUMN_PLACEMENT_POLICY);

        for (RenameColumn rename : renameColumns) {
            String fieldName = rename.fieldNames()[0];
            String newFieldName = rename.newName();

            for (Function<String, String> fieldNameToKey : fieldNameToOptionKeys) {
                String key = fieldNameToKey.apply(fieldName);
                if (newOptions.containsKey(key)) {
                    String value = newOptions.remove(key);
                    newOptions.put(fieldNameToKey.apply(newFieldName), value);
                }
            }
        }

        // case 3: option keys may contain multiple field names, as may their values
        for (String key : options.keySet()) {
            if (key.startsWith(FIELDS_PREFIX)) {
                String matchedSuffix = null;
                boolean valueContainsFieldNames = true;
                if (key.endsWith(SEQUENCE_GROUP_SORT_ORDER)) {
                    matchedSuffix = SEQUENCE_GROUP_SORT_ORDER;
                    valueContainsFieldNames = false;
                } else if (key.endsWith(SEQUENCE_GROUP)) {
                    matchedSuffix = SEQUENCE_GROUP;
                } else if (key.endsWith(NESTED_KEY)) {
                    matchedSuffix = NESTED_KEY;
                    // The value names fields of the array element.
                    valueContainsFieldNames = false;
                }

                if (matchedSuffix != null) {
                    // Both the key and value may contain field names. If we were to perform a
                    // "match then replace" operation, the conditions would become quite complex.
                    // Instead, we directly make a replacement across all instances
                    String keyFieldsStr =
                            key.substring(
                                    FIELDS_PREFIX.length() + 1,
                                    key.length() - matchedSuffix.length() - 1);
                    List<String> keyFields = Arrays.asList(keyFieldsStr.split(","));
                    List<String> newKeyFields =
                            applyNotNestedColumnRename(keyFields, renameMappings);

                    String newValue = newOptions.remove(key);
                    if (valueContainsFieldNames) {
                        newValue =
                                String.join(
                                        ",",
                                        applyNotNestedColumnRename(
                                                Arrays.asList(newValue.split(",")),
                                                renameMappings));
                    }
                    newOptions.put(
                            FIELDS_PREFIX
                                    + "."
                                    + String.join(",", newKeyFields)
                                    + "."
                                    + matchedSuffix,
                            newValue);
                }
            }
        }

        return newOptions;
    }

    // Apply column rename changes on not nested columns to the list of column names, this will not
    // change the order of the column names
    static List<String> applyNotNestedColumnRename(
            List<String> columns, Iterable<RenameColumn> renames) {
        if (Iterables.isEmpty(renames)) {
            return columns;
        }

        Map<String, String> columnNames = Maps.newHashMap();
        for (RenameColumn renameColumn : renames) {
            if (renameColumn.fieldNames().length == 1) {
                columnNames.put(renameColumn.fieldNames()[0], renameColumn.newName());
            }
        }
        return applyNotNestedColumnRename(columns, columnNames);
    }

    static List<String> applyNotNestedColumnRename(
            List<String> columns, Map<String, String> renameMapping) {

        // The order of the column names will be preserved, as a non-parallel stream is used here.
        return columns.stream()
                .map(column -> renameMapping.getOrDefault(column, column))
                .collect(Collectors.toList());
    }

    static void dropColumnValidation(TableSchema schema, DropColumn change) {
        // primary keys and partition keys can't be nested columns
        if (change.fieldNames().length > 1) {
            return;
        }
        String columnToDrop = change.fieldNames()[0];
        if (schema.partitionKeys().contains(columnToDrop)
                || schema.primaryKeys().contains(columnToDrop)) {
            throw new UnsupportedOperationException(
                    String.format("Cannot drop partition key or primary key: [%s]", columnToDrop));
        }
        assertNotUpdatingPrimaryKeyIndexColumn(schema, change.fieldNames(), "drop");
    }

    static void assertNotUpdatingPartitionKeys(
            TableSchema schema, String[] fieldNames, String operation) {
        // partition keys can't be nested columns
        if (fieldNames.length > 1) {
            return;
        }
        String fieldName = fieldNames[0];
        if (schema.partitionKeys().contains(fieldName)) {
            throw new UnsupportedOperationException(
                    String.format("Cannot %s partition column: [%s]", operation, fieldName));
        }
    }

    static void assertNotUpdatingPrimaryKeys(
            TableSchema schema, String[] fieldNames, String operation) {
        // primary keys can't be nested columns
        if (fieldNames.length > 1) {
            return;
        }
        String fieldName = fieldNames[0];
        if (schema.primaryKeys().contains(fieldName)) {
            throw new UnsupportedOperationException(
                    String.format("Cannot %s primary key", operation));
        }
    }

    static void assertNotRenamingBlobColumn(List<DataField> fields, String[] fieldNames) {
        if (fieldNames.length > 1) {
            return;
        }
        String fieldName = fieldNames[0];
        for (DataField field : fields) {
            if (field.name().equals(fieldName) && isBlobFileField(field.type())) {
                throw new UnsupportedOperationException(
                        String.format("Cannot rename BLOB column: [%s]", fieldName));
            }
        }
    }

    static void assertNotUpdatingPrimaryKeyIndexColumn(
            TableSchema schema, String[] fieldNames, String operation) {
        if (fieldNames.length > 1 || schema.primaryKeys().isEmpty()) {
            return;
        }
        String fieldName = fieldNames[0];
        CoreOptions options = new CoreOptions(schema.options());
        if (VectorIndexOptions.columns(options.toConfiguration()).contains(fieldName)
                || options.btreeIndexColumns().contains(fieldName)
                || options.bitmapIndexColumns().contains(fieldName)
                || options.multiValueIndexColumns().contains(fieldName)
                || options.fmIndexColumns().contains(fieldName)
                || options.fullTextIndexColumns().contains(fieldName)) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Cannot %s primary-key index column: [%s]", operation, fieldName));
        }
    }

    static void assertNotChangingBlobColumnType(
            List<DataField> fields, String[] fieldNames, DataType newType) {
        if (fieldNames.length > 1) {
            return;
        }
        String fieldName = fieldNames[0];
        for (DataField field : fields) {
            if (!field.name().equals(fieldName)) {
                continue;
            }
            boolean wasBlob = isBlobFileField(field.type());
            boolean willBeBlob = isBlobFileField(newType);
            if (wasBlob || willBeBlob) {
                throw new UnsupportedOperationException(
                        String.format(
                                "Cannot change column type involving BLOB: [%s] %s -> %s",
                                fieldName, field.type(), newType));
            }
            return;
        }
    }

    private abstract static class NestedColumnModifier {

        private final String[] updateFieldNames;
        private final LazyField<Identifier> identifier;

        NestedColumnModifier(String[] updateFieldNames, LazyField<Identifier> identifier) {
            this.updateFieldNames = updateFieldNames;
            this.identifier = identifier;
        }

        private void updateIntermediateColumn(
                List<DataField> newFields, List<DataField> previousFields, int depth, int prevDepth)
                throws Catalog.ColumnNotExistException, Catalog.ColumnAlreadyExistException {
            if (depth == updateFieldNames.length - 1) {
                updateLastColumn(depth, newFields, updateFieldNames[depth]);
                return;
            } else if (depth >= updateFieldNames.length) {
                // to handle the case of ARRAY or MAP type evolution
                // for instance : ARRAY<INT> -> ARRAY<BIGINT>
                // the updateFieldNames in this case is [v, element] where v is array field name
                // the depth returned by extractRowDataFields is 2 which will overflow.
                // So the logic is to go to previous depth and update the column using previous
                // fields which will have DataFields from prevDepth
                // The reason for this handling is the addition of element and value for array
                // and map type in FlinkCatalog as dummy column name
                updateLastColumn(prevDepth, previousFields, updateFieldNames[prevDepth]);
                return;
            }

            for (int i = 0; i < newFields.size(); i++) {
                DataField field = newFields.get(i);
                if (!field.name().equals(updateFieldNames[depth])) {
                    continue;
                }
                List<DataField> nestedFields = new ArrayList<>();
                int newDepth = extractRowDataFields(field.type(), nestedFields, depth + 1);
                updateIntermediateColumn(nestedFields, newFields, newDepth, depth);
                field = newFields.get(i);
                newFields.set(
                        i,
                        new DataField(
                                field.id(),
                                field.name(),
                                wrapNewRowType(field.type(), nestedFields),
                                field.description(),
                                field.defaultValue(),
                                field.generationExpression()));
                return;
            }

            throw new Catalog.ColumnNotExistException(
                    identifier.get(),
                    String.join(".", Arrays.asList(updateFieldNames).subList(0, depth + 1)));
        }

        public void updateIntermediateColumn(List<DataField> newFields, int depth)
                throws Catalog.ColumnNotExistException, Catalog.ColumnAlreadyExistException {
            updateIntermediateColumn(newFields, newFields, depth, depth);
        }

        private int extractRowDataFields(DataType type, List<DataField> nestedFields, int depth) {
            switch (type.getTypeRoot()) {
                case ROW:
                    nestedFields.addAll(((RowType) type).getFields());
                    return depth;
                case ARRAY:
                    return extractRowDataFields(
                            ((ArrayType) type).getElementType(), nestedFields, depth + 1);
                case MAP:
                    // Some clients use placeholders other than "value" for map values.
                    checkArgument(
                            depth >= updateFieldNames.length
                                    || !"key".equalsIgnoreCase(updateFieldNames[depth]),
                            "Cannot alter a map key in column path '%s'.",
                            String.join(".", updateFieldNames));
                    return extractRowDataFields(
                            ((MapType) type).getValueType(), nestedFields, depth + 1);
                default:
                    return depth;
            }
        }

        private DataType wrapNewRowType(DataType type, List<DataField> nestedFields) {
            switch (type.getTypeRoot()) {
                case ROW:
                    return new RowType(type.isNullable(), nestedFields);
                case ARRAY:
                    return new ArrayType(
                            type.isNullable(),
                            wrapNewRowType(((ArrayType) type).getElementType(), nestedFields));
                case MAP:
                    MapType mapType = (MapType) type;
                    return new MapType(
                            type.isNullable(),
                            mapType.getKeyType(),
                            wrapNewRowType(mapType.getValueType(), nestedFields));
                default:
                    return type;
            }
        }

        protected abstract void updateLastColumn(
                int depth, List<DataField> newFields, String fieldName)
                throws Catalog.ColumnNotExistException, Catalog.ColumnAlreadyExistException;

        protected void assertColumnExists(
                List<DataField> newFields, String fieldName, LazyField<Identifier> lazyIdentifier)
                throws Catalog.ColumnNotExistException {
            for (DataField field : newFields) {
                if (field.name().equals(fieldName)) {
                    return;
                }
            }
            throw new Catalog.ColumnNotExistException(
                    lazyIdentifier.get(), getLastFieldName(fieldName));
        }

        protected void assertColumnNotExists(
                List<DataField> newFields, String fieldName, LazyField<Identifier> lazyIdentifier)
                throws Catalog.ColumnAlreadyExistException {
            for (DataField field : newFields) {
                if (field.name().equals(fieldName)) {
                    throw new Catalog.ColumnAlreadyExistException(
                            lazyIdentifier.get(), getLastFieldName(fieldName));
                }
            }
        }

        private String getLastFieldName(String fieldName) {
            List<String> fieldNames = new ArrayList<>();
            for (int i = 0; i + 1 < updateFieldNames.length; i++) {
                fieldNames.add(updateFieldNames[i]);
            }
            fieldNames.add(fieldName);
            return String.join(".", fieldNames);
        }
    }

    static void updateNestedColumn(
            List<DataField> newFields,
            String[] updateFieldNames,
            BiFunction<DataField, Integer, DataField> updateFunc,
            LazyField<Identifier> lazyIdentifier)
            throws Catalog.ColumnNotExistException, Catalog.ColumnAlreadyExistException {
        new NestedColumnModifier(updateFieldNames, lazyIdentifier) {
            @Override
            protected void updateLastColumn(int depth, List<DataField> newFields, String fieldName)
                    throws Catalog.ColumnNotExistException {
                for (int i = 0; i < newFields.size(); i++) {
                    DataField field = newFields.get(i);
                    if (!field.name().equals(fieldName)) {
                        continue;
                    }

                    newFields.set(i, updateFunc.apply(field, depth));
                    return;
                }

                throw new Catalog.ColumnNotExistException(
                        lazyIdentifier.get(), String.join(".", updateFieldNames));
            }
        }.updateIntermediateColumn(newFields, 0);
    }

    /**
     * Whether an option change is a semantic no-op: 'primary-key'/'partition' are normalized into
     * dedicated schema fields (old value null), and 'type' compares case-insensitively, defaulting
     * when unset.
     */
    static boolean isUnchangedNormalizedKey(
            String key,
            @Nullable String oldValue,
            @Nullable String newValue,
            TableSchema tableSchema) {
        return isUnchangedNormalizedKey(
                key, oldValue, newValue, tableSchema.primaryKeys(), tableSchema.partitionKeys());
    }

    /**
     * Overload for callers holding the primary/partition keys rather than a {@link TableSchema}.
     */
    static boolean isUnchangedNormalizedKey(
            String key,
            @Nullable String oldValue,
            @Nullable String newValue,
            List<String> primaryKeys,
            List<String> partitionKeys) {
        if (newValue == null) {
            return false;
        }
        if (CoreOptions.TYPE.key().equals(key)) {
            // 'type' compares case-insensitively (like convertToEnum); an unset type is the default
            String effectiveOld =
                    oldValue == null ? CoreOptions.TYPE.defaultValue().toString() : oldValue;
            return newValue.equalsIgnoreCase(effectiveOld);
        }
        if (oldValue != null) {
            return false;
        }
        if (CoreOptions.PRIMARY_KEY.key().equals(key)) {
            return normalizeKeyList(newValue).equals(primaryKeys);
        }
        if (CoreOptions.PARTITION.key().equals(key)) {
            return normalizeKeyList(newValue).equals(partitionKeys);
        }
        return false;
    }

    private static List<String> normalizeKeyList(String value) {
        return Arrays.stream(value.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toList());
    }

    static void checkAlterTableOption(
            Map<String, String> options, String key, @Nullable String oldValue, String newValue) {
        if (CoreOptions.IMMUTABLE_OPTIONS.contains(key)) {
            throw new UnsupportedOperationException(
                    String.format("Change '%s' is not supported yet.", key));
        }

        if (DATA_FILE_EXTERNAL_PATHS_STRATEGY.key().equals(key)) {
            SchemaValidation.validateExternalPathStrategyChange(oldValue, newValue);
        }

        if (CoreOptions.DATA_EVOLUTION_NESTED_FIELD_ENABLED.key().equals(key)) {
            boolean oldEnabled =
                    oldValue == null
                            ? CoreOptions.DATA_EVOLUTION_NESTED_FIELD_ENABLED.defaultValue()
                            : Boolean.parseBoolean(oldValue);
            boolean newEnabled = Boolean.parseBoolean(newValue);
            if (oldEnabled && !newEnabled) {
                throw new UnsupportedOperationException(
                        String.format("Cannot disable table option '%s'.", key));
            }
        }

        if (CoreOptions.BUCKET.key().equals(key)) {
            int oldBucket =
                    oldValue == null
                            ? CoreOptions.BUCKET.defaultValue()
                            : Integer.parseInt(oldValue);
            int newBucket = Integer.parseInt(newValue);

            if (oldBucket == -1) {
                throw new UnsupportedOperationException("Cannot change bucket when it is -1.");
            }
            if (newBucket == -1) {
                throw new UnsupportedOperationException("Cannot change bucket to -1.");
            }
        }

        if (DELETION_VECTORS_ENABLED.key().equals(key)) {
            boolean dvModifiable =
                    Boolean.parseBoolean(
                            options.getOrDefault(
                                    DELETION_VECTORS_MODIFIABLE.key(),
                                    DELETION_VECTORS_MODIFIABLE.defaultValue().toString()));
            if (!dvModifiable) {
                boolean oldDv =
                        oldValue == null
                                ? DELETION_VECTORS_ENABLED.defaultValue()
                                : Boolean.parseBoolean(oldValue);
                boolean newDv = Boolean.parseBoolean(newValue);

                if (oldDv != newDv) {
                    throw new UnsupportedOperationException(
                            String.format(
                                    "Cannot change deletion vectors mode from %s to %s. If modifying table deletion-vectors mode without full-compaction, this may result in data duplication. "
                                            + "If you are confident, you can set table option '%s' = 'true' to allow deletion vectors modification.",
                                    oldDv, newDv, DELETION_VECTORS_MODIFIABLE.key()));
                }
            }
        }

        if (IGNORE_DELETE.key().equals(key)) {
            boolean oldIgnoreDelete =
                    oldValue == null
                            ? IGNORE_DELETE.defaultValue()
                            : Boolean.parseBoolean(oldValue);
            boolean newIgnoreDelete = Boolean.parseBoolean(newValue);
            if (oldIgnoreDelete && !newIgnoreDelete) {
                throw new UnsupportedOperationException(
                        String.format("Cannot change %s from true to false.", IGNORE_DELETE.key()));
            }
        }

        if (PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key().equals(key)) {
            boolean oldRemoveRecordOnDelete =
                    oldValue == null
                            ? PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.defaultValue()
                            : Boolean.parseBoolean(oldValue);
            boolean newRemoveRecordOnDelete = Boolean.parseBoolean(newValue);
            if (oldRemoveRecordOnDelete && !newRemoveRecordOnDelete) {
                throw new UnsupportedOperationException(
                        String.format(
                                "Cannot change %s from true to false.",
                                PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key()));
            }
        }

        if (IGNORE_UPDATE_BEFORE.key().equals(key)) {
            boolean oldIgnoreUpdateBefore =
                    oldValue == null
                            ? IGNORE_UPDATE_BEFORE.defaultValue()
                            : Boolean.parseBoolean(oldValue);
            boolean newIgnoreUpdateBefore = Boolean.parseBoolean(newValue);
            if (oldIgnoreUpdateBefore && !newIgnoreUpdateBefore) {
                throw new UnsupportedOperationException(
                        String.format(
                                "Cannot change %s from true to false.",
                                IGNORE_UPDATE_BEFORE.key()));
            }
        }

        if (CLUSTERING_COLUMNS.key().equals(key)) {
            if (options.containsKey(PK_CLUSTERING_OVERRIDE.key())) {
                throw new UnsupportedOperationException(
                        String.format(
                                "Cannot change %s when %s enabled.",
                                CLUSTERING_COLUMNS.key(), PK_CLUSTERING_OVERRIDE.key()));
            }
        }
    }

    static void checkResetTableOption(Map<String, String> options, String key) {
        if (CoreOptions.IMMUTABLE_OPTIONS.contains(key)) {
            throw new UnsupportedOperationException(
                    String.format("Change '%s' is not supported yet.", key));
        }

        if (CoreOptions.BUCKET.key().equals(key)) {
            throw new UnsupportedOperationException(String.format("Cannot reset %s.", key));
        }

        if (DELETION_VECTORS_ENABLED.key().equals(key)) {
            checkAlterTableOption(
                    options,
                    key,
                    options.get(key),
                    DELETION_VECTORS_ENABLED.defaultValue().toString());
        }

        if (CoreOptions.DATA_EVOLUTION_NESTED_FIELD_ENABLED.key().equals(key)) {
            checkAlterTableOption(
                    options,
                    key,
                    options.get(key),
                    CoreOptions.DATA_EVOLUTION_NESTED_FIELD_ENABLED.defaultValue().toString());
        }

        if (IGNORE_DELETE.key().equals(key)) {
            checkAlterTableOption(
                    options, key, options.get(key), IGNORE_DELETE.defaultValue().toString());
        }

        if (IGNORE_UPDATE_BEFORE.key().equals(key)) {
            checkAlterTableOption(
                    options, key, options.get(key), IGNORE_UPDATE_BEFORE.defaultValue().toString());
        }

        if (PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key().equals(key)) {
            checkAlterTableOption(
                    options,
                    key,
                    options.get(key),
                    PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.defaultValue().toString());
        }

        if (options.containsKey(PK_CLUSTERING_OVERRIDE.key())
                && CLUSTERING_COLUMNS.key().equals(key)) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Cannot reset %s when %s enabled.", key, PK_CLUSTERING_OVERRIDE.key()));
        }
    }

    static void checkAlterTablePath(String key) {
        if (CoreOptions.PATH.key().equalsIgnoreCase(key)) {
            throw new UnsupportedOperationException("Change path is not supported yet.");
        }
    }

    static Identifier identifierFromPath(String tablePath, boolean ignoreIfUnknownDatabase) {
        return identifierFromPath(tablePath, ignoreIfUnknownDatabase, null);
    }

    static Identifier identifierFromPath(
            String tablePath, boolean ignoreIfUnknownDatabase, @Nullable String branchName) {
        if (DEFAULT_MAIN_BRANCH.equals(branchName)) {
            branchName = null;
        }

        String[] paths = tablePath.split("/");
        if (paths.length < 2) {
            if (!ignoreIfUnknownDatabase) {
                throw new IllegalArgumentException(
                        String.format(
                                "Path '%s' is not a valid path, please use catalog table path instead: 'warehouse_path/your_database.db/your_table'.",
                                tablePath));
            }
            return new Identifier(UNKNOWN_DATABASE, paths[0]);
        }

        String database = paths[paths.length - 2];
        int index = database.lastIndexOf(DB_SUFFIX);
        if (index == -1) {
            if (!ignoreIfUnknownDatabase) {
                throw new IllegalArgumentException(
                        String.format(
                                "Path '%s' is not a valid path, please use catalog table path instead: 'warehouse_path/your_database.db/your_table'.",
                                tablePath));
            }
            return new Identifier(UNKNOWN_DATABASE, paths[paths.length - 1], branchName, null);
        }
        database = database.substring(0, index);

        return new Identifier(database, paths[paths.length - 1], branchName, null);
    }

    static TableSchema fromPath(FileIO fileIO, Path path) {
        try {
            return tryFromPath(fileIO, path);
        } catch (FileNotFoundException e) {
            throw new RuntimeException(e.getMessage(), e);
        }
    }

    static TableSchema tryFromPath(FileIO fileIO, Path path) throws FileNotFoundException {
        try {
            return TableSchema.fromJson(fileIO.readFileUtf8(path));
        } catch (FileNotFoundException e) {
            throw e;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * The effective value of {@link CoreOptions#FIELD_ID_ONE_BASED} for a raw option string, parsed
     * strictly: an invalid value is rejected here instead of being persisted as an accidental
     * {@code false} that the immutability check would then freeze forever.
     */
    private static boolean fieldIdOneBasedValue(@Nullable String value) {
        if (value == null) {
            return CoreOptions.FIELD_ID_ONE_BASED.defaultValue();
        }
        Options options = new Options();
        options.setString(CoreOptions.FIELD_ID_ONE_BASED.key(), value);
        return options.get(CoreOptions.FIELD_ID_ONE_BASED);
    }
}
