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

package org.apache.paimon.hive.clone;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.hive.HiveCatalog;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.StringUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static org.apache.paimon.CoreOptions.FILE_FORMAT;
import static org.apache.paimon.utils.Preconditions.checkState;

/**
 * Creates the target table of a clone from Hive, or checks the existing one. It does not depend on
 * an engine, so Flink and Spark can share it.
 */
public class HiveCloneSchemaOperator {

    private static final Logger LOG = LoggerFactory.getLogger(HiveCloneSchemaOperator.class);

    private final HiveCatalog hiveCatalog;
    private final Catalog targetCatalog;
    @Nullable private final String preferFileFormat;
    private final boolean cloneIfExists;
    private final boolean copyFiles;

    public HiveCloneSchemaOperator(
            HiveCatalog hiveCatalog,
            Catalog targetCatalog,
            @Nullable String preferFileFormat,
            boolean cloneIfExists,
            boolean copyFiles) {
        this.hiveCatalog = hiveCatalog;
        this.targetCatalog = targetCatalog;
        this.preferFileFormat = preferFileFormat;
        this.cloneIfExists = cloneIfExists;
        this.copyFiles = copyFiles;
    }

    /**
     * Returns the type of the partitions of the target: the one of the existing table, or the one
     * the table would be created with. Unlike {@link #execute}, it creates nothing, so a caller can
     * check what depends on the partitions before the target exists.
     */
    public RowType partitionType(Identifier source, Identifier target) throws Exception {
        try {
            return asFileStoreTable(targetCatalog.getTable(target), target)
                    .schema()
                    .logicalPartitionType();
        } catch (Catalog.TableNotExistException e) {
            Schema schema = HiveCloneUtils.hiveTableToPaimonSchema(hiveCatalog, source, copyFiles);
            return new RowType(schema.fields()).project(schema.partitionKeys());
        }
    }

    private static FileStoreTable asFileStoreTable(Table existedTable, Identifier target) {
        checkState(
                existedTable instanceof FileStoreTable,
                String.format(
                        "existed paimon table '%s' is not a FileStoreTable, but a %s",
                        target, existedTable.getClass().getName()));
        return (FileStoreTable) existedTable;
    }

    /**
     * Creates the target table, or checks that the existing one can receive the clone.
     *
     * @return empty if the target exists and is skipped because clone_if_exists is false, else
     *     whether the files of the source can be cloned as splits
     */
    public Optional<Boolean> execute(Identifier source, Identifier target) throws Exception {
        // create database if not exists
        Map<String, String> databaseOptions =
                HiveCloneUtils.getDatabaseOptions(hiveCatalog, source.getDatabaseName());
        targetCatalog.createDatabase(target.getDatabaseName(), true, databaseOptions);

        Schema schema = HiveCloneUtils.hiveTableToPaimonSchema(hiveCatalog, source, copyFiles);
        Map<String, String> options = schema.options();

        // check support clone splits
        boolean supportCloneSplits =
                Boolean.parseBoolean(options.get(HiveCloneUtils.SUPPORT_CLONE_SPLITS));
        options.remove(HiveCloneUtils.SUPPORT_CLONE_SPLITS);
        if (supportCloneSplits) {
            if (!StringUtils.isNullOrWhitespaceOnly(preferFileFormat)) {
                options.put(CoreOptions.FILE_FORMAT.key(), preferFileFormat);
            }
        }

        // only support Hive to unaware-bucket table now
        options.put(CoreOptions.BUCKET.key(), "-1");
        schema =
                new Schema(
                        schema.fields(),
                        schema.partitionKeys(),
                        schema.primaryKeys(),
                        options,
                        schema.comment());
        try {
            Table existedTable = targetCatalog.getTable(target);

            if (!cloneIfExists) {
                LOG.info(
                        "Target table '{}' already exists and clone_if_exists is false, skipping clone operation.",
                        target);
                return Optional.empty();
            }

            FileStoreTable existedFileStoreTable = asFileStoreTable(existedTable, target);
            checkCompatible(schema, existedFileStoreTable);
            if (copyFiles) {
                checkReadableFields(
                        schema.fields(),
                        existedFileStoreTable.schema().fields(),
                        existedTable.fullName());
            }

            LOG.info("paimon table '{}' already exists, use it as target table.", target);
        } catch (Catalog.TableNotExistException e) {
            LOG.info("create target paimon table '{}'.", target);

            targetCatalog.createTable(target, schema, false);
        }
        if (copyFiles) {
            // the catalog may have added default options to a created table
            Table targetTable = targetCatalog.getTable(target);
            checkNotReadByPosition(
                    options.get(FILE_FORMAT.key()), targetTable.options(), targetTable.fullName());
        }

        return Optional.of(supportCloneSplits);
    }

    /**
     * Copied files keep the columns they were written with, but are read with the latest schema of
     * the target, which matches columns and the fields of structs, also of structs in arrays and
     * maps, by name and reads missing ones as null. So the target must have every source field with
     * the same type, and all its fields, elements and map values must be nullable as Hive columns
     * are.
     */
    @VisibleForTesting
    static void checkReadableFields(
            List<DataField> sourceFields, List<DataField> existedFields, String existedTableName) {
        checkState(
                canReadFields(sourceFields, existedFields),
                "Can not copy data files to existed paimon table %s because it does not have all "
                        + "the fields of the source table with the same types, or has a NOT NULL "
                        + "field. Source fields are %s, existed fields are %s.",
                existedTableName,
                sourceFields,
                existedFields);
    }

    private static boolean canReadFields(
            List<DataField> sourceFields, List<DataField> existedFields) {
        Map<String, DataType> existedTypes = new HashMap<>();
        for (DataField existed : existedFields) {
            if (!existed.type().isNullable()) {
                return false;
            }
            existedTypes.put(existed.name(), existed.type());
        }
        for (DataField source : sourceFields) {
            DataType existed = existedTypes.get(source.name());
            if (existed == null || !canRead(source.type(), existed)) {
                return false;
            }
        }
        return true;
    }

    private static boolean canRead(DataType source, DataType existed) {
        if (source instanceof RowType && existed instanceof RowType) {
            return canReadFields(((RowType) source).getFields(), ((RowType) existed).getFields());
        }
        if (source instanceof ArrayType && existed instanceof ArrayType) {
            return canReadElement(
                    ((ArrayType) source).getElementType(), ((ArrayType) existed).getElementType());
        }
        if (source instanceof MapType && existed instanceof MapType) {
            MapType sourceMap = (MapType) source;
            MapType existedMap = (MapType) existed;
            return sourceMap
                            .getKeyType()
                            .copy(true)
                            .equalsIgnoreFieldId(existedMap.getKeyType().copy(true))
                    && canReadElement(sourceMap.getValueType(), existedMap.getValueType());
        }
        return source.copy(true).equalsIgnoreFieldId(existed);
    }

    private static boolean canReadElement(DataType source, DataType existed) {
        return existed.isNullable() && canRead(source, existed);
    }

    /**
     * A table forcing positional schema evolution reads the fields of ORC files by position. Only
     * the selected non-partition fields of a file are read, so which column of a copied file a
     * field gets would depend on the query.
     */
    private static void checkNotReadByPosition(
            String format, Map<String, String> options, String tableName) {
        if (!"orc".equals(format)) {
            return;
        }
        String prefix = "orc.";
        for (Map.Entry<String, String> option : options.entrySet()) {
            String key = option.getKey();
            checkState(
                    !(key.regionMatches(true, 0, prefix, 0, prefix.length())
                            && key.substring(prefix.length()).equals("force.positional.evolution")
                            && Boolean.parseBoolean(option.getValue().trim())),
                    "Can not copy data files to paimon table %s because it reads ORC files by "
                            + "position, as option '%s' is true.",
                    tableName,
                    key);
        }
    }

    private void checkCompatible(Schema sourceSchema, FileStoreTable existedTable) {
        Schema existedSchema = existedTable.schema().toSchema();

        // check primary keys
        checkState(
                existedSchema.primaryKeys().isEmpty(),
                "Can not clone data to existed paimon table which has primary keys. Existed paimon table is "
                        + existedTable.fullName());

        // check bucket
        checkState(
                existedTable.coreOptions().bucket() == -1,
                "Can not clone data to existed paimon table which bucket is not -1. Existed paimon table is "
                        + existedTable.fullName());

        // check format
        checkState(
                Objects.equals(
                        sourceSchema.options().get(FILE_FORMAT.key()),
                        existedTable.coreOptions().formatType()),
                "source table format is not compatible with existed paimon table format. Existed paimon table is "
                        + existedTable.fullName());

        // check partition keys
        List<String> sourcePartitionFields = sourceSchema.partitionKeys();
        List<String> existedPartitionFields = existedSchema.partitionKeys();

        checkState(
                sourcePartitionFields.size() == existedPartitionFields.size()
                        && new HashSet<>(existedPartitionFields).containsAll(sourcePartitionFields),
                "source table partition keys is not compatible with existed paimon table partition keys. Existed paimon table is "
                        + existedTable.fullName());

        // check all fields
        List<DataField> sourceFields = sourceSchema.fields();
        List<DataField> existedFields = existedSchema.fields();

        checkState(
                existedFields.size() >= sourceFields.size(),
                "source table fields are not compatible with existed paimon table fields. Existed paimon table is "
                        + existedTable.fullName());
    }
}
