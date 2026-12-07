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
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.hive.HiveCatalog;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.migrate.FileMetaUtils;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FileStorePathFactory;

import org.apache.commons.collections.CollectionUtils;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.PrimaryKeysRequest;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import static org.apache.paimon.CoreOptions.PARTITION_DEFAULT_NAME;
import static org.apache.paimon.hive.HiveTypeUtils.toPaimonType;

/** Utils for cloning Hive table to Paimon table. */
public class HiveCloneUtils {

    private static final Logger LOG = LoggerFactory.getLogger(HiveCloneUtils.class);

    public static final Predicate<FileStatus> HIDDEN_PATH_FILTER =
            p -> !p.getPath().getName().startsWith("_") && !p.getPath().getName().startsWith(".");

    public static final String SUPPORT_CLONE_SPLITS = "support.clone.splits";

    public static Map<String, String> getDatabaseOptions(
            HiveCatalog hiveCatalog, String databaseName) throws Exception {
        IMetaStoreClient client = hiveCatalog.getHmsClient();
        Database database = client.getDatabase(databaseName);
        Map<String, String> paimonOptions = new HashMap<>();
        if (database.getDescription() != null) {
            paimonOptions.put("comment", database.getDescription());
        }
        return paimonOptions;
    }

    public static List<Identifier> listTables(
            HiveCatalog hiveCatalog,
            @Nullable List<String> includedTables,
            @Nullable List<String> excludedTables)
            throws Exception {
        Set<String> includedTableSet = new HashSet<>();
        if (CollectionUtils.isNotEmpty(includedTables)) {
            includedTableSet.addAll(includedTables);
        }
        Set<String> excludedTableSet = new HashSet<>();
        if (CollectionUtils.isNotEmpty(excludedTables)) {
            excludedTableSet.addAll(excludedTables);
        }
        IMetaStoreClient client = hiveCatalog.getHmsClient();
        List<Identifier> results = new ArrayList<>();
        for (String database : client.getAllDatabases()) {
            for (String table : client.getAllTables(database)) {
                Identifier identifier = Identifier.create(database, table);
                if (excludedTableSet.contains(identifier.getFullName())) {
                    continue;
                }
                if (CollectionUtils.isEmpty(includedTableSet)
                        || includedTableSet.contains(identifier.getFullName())) {
                    results.add(identifier);
                }
            }
        }
        return results;
    }

    public static List<Identifier> listTables(
            HiveCatalog hiveCatalog,
            String database,
            @Nullable List<String> includedTables,
            @Nullable List<String> excludedTables)
            throws Exception {
        Set<String> includedTableSet = new HashSet<>();
        if (CollectionUtils.isNotEmpty(includedTables)) {
            includedTableSet.addAll(includedTables);
        }
        Set<String> excludedTableSet = new HashSet<>();
        if (CollectionUtils.isNotEmpty(excludedTables)) {
            excludedTableSet.addAll(excludedTables);
        }
        IMetaStoreClient client = hiveCatalog.getHmsClient();
        List<Identifier> results = new ArrayList<>();
        for (String table : client.getAllTables(database)) {
            Identifier identifier = Identifier.create(database, table);
            if (excludedTableSet.contains(identifier.getFullName())) {
                continue;
            }
            if (CollectionUtils.isEmpty(includedTableSet)
                    || includedTableSet.contains(identifier.getFullName())) {
                results.add(identifier);
            }
        }
        return results;
    }

    public static Schema hiveTableToPaimonSchema(HiveCatalog hiveCatalog, Identifier identifier)
            throws Exception {
        return hiveTableToPaimonSchema(hiveCatalog, identifier, false);
    }

    /**
     * Checks that the data files of all the tables can be copied as they are, so that a clone of
     * many tables fails before creating any of them.
     */
    public static void checkCopyFilesSupported(
            HiveCatalog hiveCatalog, List<Identifier> identifiers) throws Exception {
        IMetaStoreClient client = hiveCatalog.getHmsClient();
        List<String> errors = new ArrayList<>();
        for (Identifier identifier : identifiers) {
            Table hiveTable =
                    client.getTable(identifier.getDatabaseName(), identifier.getObjectName());
            try {
                HiveCloneExtractor.getExtractor(hiveTable).extractOptions(hiveTable, true);
            } catch (UnsupportedOperationException e) {
                errors.add(identifier.getFullName() + ": " + e.getMessage());
            }
        }
        if (!errors.isEmpty()) {
            throw new UnsupportedOperationException(
                    "Can not copy the data files of these tables, exclude them or clone without copy_files:\n"
                            + String.join("\n", errors));
        }
    }

    /** The partition value Hive uses for null. */
    public static String defaultPartitionName(HiveCatalog hiveCatalog) throws Exception {
        return hiveCatalog
                .getHmsClient()
                .getConfigValue("hive.exec.default.partition.name", "__HIVE_DEFAULT_PARTITION__");
    }

    /**
     * Commits files copied by {@link HiveCloneFileCopier} to a table. Only the partitions which
     * receive files are replaced, also if the table sets {@code dynamic-partition-overwrite} to
     * false, which would replace the whole table. A file without rows is deleted instead of
     * committed, because it has nothing to read, and a data evolution table can not give it a range
     * of row ids.
     */
    public static void commitFiles(FileStoreTable table, Map<BinaryRow, List<DataFileMeta>> files)
            throws Exception {
        Map<BinaryRow, List<DataFileMeta>> withRows = new HashMap<>();
        Map<BinaryRow, List<DataFileMeta>> withoutRows = new HashMap<>();
        for (Map.Entry<BinaryRow, List<DataFileMeta>> entry : files.entrySet()) {
            for (DataFileMeta file : entry.getValue()) {
                (file.rowCount() > 0 ? withRows : withoutRows)
                        .computeIfAbsent(entry.getKey(), k -> new ArrayList<>())
                        .add(file);
            }
        }
        deleteFiles(table, withoutRows);
        if (withRows.isEmpty()) {
            return;
        }
        List<CommitMessage> commitMessages = new ArrayList<>();
        for (Map.Entry<BinaryRow, List<DataFileMeta>> entry : withRows.entrySet()) {
            commitMessages.add(
                    FileMetaUtils.createCommitMessage(entry.getKey(), 0, entry.getValue()));
        }
        try (BatchTableCommit commit =
                table.copy(
                                Collections.singletonMap(
                                        CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "true"))
                        .newBatchWriteBuilder()
                        .withOverwrite()
                        .newCommit()) {
            commit.commit(commitMessages);
        }
    }

    /**
     * Deletes files copied by {@link HiveCloneFileCopier} which no commit references, after a
     * failure. Do not call it once the commit of the files has started, because the commit may have
     * succeeded.
     */
    /**
     * Deletes the files which the copiers of a clone have written to the partitions, found by the
     * identifier of the clone in their names. It does not depend on the results of the copiers, so
     * it also deletes the files of a copier whose result is lost, for example because it is
     * rejected by the engine. Only use it when no file of the clone is referenced.
     *
     * @throws IOException if a directory can not be listed, after deleting the files of the others
     */
    public static void deleteFilesOfClone(
            FileStoreTable table, String cloneId, Collection<BinaryRow> partitions)
            throws IOException {
        FileStorePathFactory pathFactory = table.store().pathFactory();
        IOException failure = null;
        for (BinaryRow partition : partitions) {
            String prefix =
                    HiveCloneFileCopier.fileNamePrefix(
                            pathFactory.createDataFilePathFactory(partition, 0).dataFilePrefix(),
                            cloneId);
            for (Path dir : dataDirectories(pathFactory, partition)) {
                try {
                    if (!table.fileIO().exists(dir)) {
                        continue;
                    }
                    for (FileStatus status : table.fileIO().listStatus(dir)) {
                        if (!status.isDir() && status.getPath().getName().startsWith(prefix)) {
                            table.fileIO().deleteQuietly(status.getPath());
                        }
                    }
                } catch (IOException e) {
                    if (failure == null) {
                        failure = e;
                    } else {
                        failure.addSuppressed(e);
                    }
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    /** The directories which can hold the files of a partition, the external ones included. */
    private static List<Path> dataDirectories(
            FileStorePathFactory pathFactory, BinaryRow partition) {
        List<Path> directories = new ArrayList<>();
        directories.add(pathFactory.bucketPath(partition, 0));
        List<Path> externalPaths = pathFactory.getExternalPaths();
        if (externalPaths != null) {
            for (Path externalPath : externalPaths) {
                directories.add(
                        new Path(externalPath, pathFactory.relativeBucketPath(partition, 0)));
            }
        }
        return directories;
    }

    public static void deleteFiles(FileStoreTable table, Map<BinaryRow, List<DataFileMeta>> files) {
        for (Map.Entry<BinaryRow, List<DataFileMeta>> entry : files.entrySet()) {
            DataFilePathFactory pathFactory =
                    table.store().pathFactory().createDataFilePathFactory(entry.getKey(), 0);
            for (DataFileMeta file : entry.getValue()) {
                table.fileIO().deleteQuietly(pathFactory.toPath(file));
            }
        }
    }

    /**
     * Converts a Hive table to a Paimon schema.
     *
     * @param copyFiles whether the data files are copied as they are instead of being read and
     *     rewritten, which changes the options of the schema
     */
    public static Schema hiveTableToPaimonSchema(
            HiveCatalog hiveCatalog, Identifier identifier, boolean copyFiles) throws Exception {
        String database = identifier.getDatabaseName();
        String table = identifier.getObjectName();

        IMetaStoreClient client = hiveCatalog.getHmsClient();
        // check primary key
        PrimaryKeysRequest primaryKeysRequest = new PrimaryKeysRequest(database, table);
        try {
            if (!client.getPrimaryKeys(primaryKeysRequest).isEmpty()) {
                throw new IllegalArgumentException("Can't migrate primary key table yet.");
            }
        } catch (Exception e) {
            LOG.warn(
                    "Your Hive version is low which not support get_primary_keys, skip primary key check firstly!");
        }

        Table hiveTable = client.getTable(database, table);
        HiveCloneExtractor extractor = HiveCloneExtractor.getExtractor(hiveTable);
        List<FieldSchema> fields = extractor.extractSchema(client, hiveTable, database, table);
        List<String> partitionKeys = extractor.extractPartitionKeys(hiveTable);
        Map<String, String> options = extractor.extractOptions(hiveTable, copyFiles);
        if (hiveTable.isSetPartitionKeys()) {
            options.put(PARTITION_DEFAULT_NAME.key(), defaultPartitionName(hiveCatalog));
        }

        Schema.Builder schemaBuilder =
                Schema.newBuilder()
                        .comment(options.get("comment"))
                        .options(options)
                        .partitionKeys(partitionKeys);

        fields.forEach(
                field ->
                        schemaBuilder.column(
                                field.getName(),
                                toPaimonType(field.getType()),
                                field.getComment()));

        return schemaBuilder.build();
    }

    public static List<HivePartitionFiles> listFiles(
            HiveCatalog hiveCatalog,
            Identifier identifier,
            RowType partitionRowType,
            String defaultPartitionName,
            @Nullable PartitionPredicate predicate)
            throws Exception {
        return listFiles(
                hiveCatalog, identifier, partitionRowType, defaultPartitionName, predicate, false);
    }

    /**
     * Lists the files of a Hive table by partition.
     *
     * @param recursive whether to also list the files in sub directories of each partition,
     *     skipping hidden directories whose names start with '_' or '.'
     */
    public static List<HivePartitionFiles> listFiles(
            HiveCatalog hiveCatalog,
            Identifier identifier,
            RowType partitionRowType,
            String defaultPartitionName,
            @Nullable PartitionPredicate predicate,
            boolean recursive)
            throws Exception {
        IMetaStoreClient client = hiveCatalog.getHmsClient();
        Table sourceTable =
                client.getTable(identifier.getDatabaseName(), identifier.getTableName());
        return HiveCloneExtractor.getExtractor(sourceTable)
                .extractFiles(
                        hiveCatalog.options(),
                        hiveCatalog.getHmsClient(),
                        sourceTable,
                        hiveCatalog.fileIO(),
                        identifier,
                        partitionRowType,
                        defaultPartitionName,
                        predicate,
                        recursive);
    }

    @Nullable
    static String parseFormat(StorageDescriptor sd) {
        SerDeInfo serdeInfo = sd.getSerdeInfo();
        if (serdeInfo == null) {
            return null;
        }
        String serLib =
                serdeInfo.getSerializationLib() == null
                        ? ""
                        : serdeInfo.getSerializationLib().toLowerCase(Locale.ROOT);
        String inputFormat = sd.getInputFormat() == null ? "" : sd.getInputFormat();
        if (serLib.contains("avro")) {
            return "avro";
        } else if (serLib.contains("parquet")) {
            return "parquet";
        } else if (serLib.contains("orc")) {
            return "orc";
        } else if (inputFormat.contains("Text")) {
            if (serLib.contains("json")) {
                return "json";
            } else {
                return "csv";
            }
        }
        return null;
    }

    public static String parseFormat(Table table) {
        String format = parseFormat(table.getSd());
        if (format == null) {
            throw new UnsupportedOperationException("Unknown table format:" + table);
        }
        return format;
    }

    public static String parseFormat(Partition partition) {
        String format = parseFormat(partition.getSd());
        if (format == null) {
            throw new UnsupportedOperationException("Unknown partition format: " + partition);
        }
        return format;
    }
}
