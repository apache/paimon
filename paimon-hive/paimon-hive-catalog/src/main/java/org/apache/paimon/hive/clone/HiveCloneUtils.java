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

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.client.ClientPool;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.hive.HiveCatalog;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Either;

import org.apache.commons.collections.CollectionUtils;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.thrift.TException;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import static org.apache.paimon.CoreOptions.PARTITION_DEFAULT_NAME;
import static org.apache.paimon.hive.HiveTableUtils.checkPrimaryKey;
import static org.apache.paimon.hive.HiveTypeUtils.toPaimonType;

/** Utils for cloning Hive table to Paimon table. */
public class HiveCloneUtils {

    public static final Predicate<FileStatus> HIDDEN_PATH_FILTER =
            p -> !p.getPath().getName().startsWith("_") && !p.getPath().getName().startsWith(".");

    public static final String SUPPORT_CLONE_SPLITS = "support.clone.splits";

    public static Map<String, String> getDatabaseOptions(
            HiveCatalog hiveCatalog, String databaseName) throws Exception {
        Database database = hiveCatalog.clients().run(client -> client.getDatabase(databaseName));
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
        ClientPool<IMetaStoreClient, TException> clients = hiveCatalog.clients();
        List<Identifier> results = new ArrayList<>();
        for (String database : clients.run(IMetaStoreClient::getAllDatabases)) {
            for (String table : clients.run(client -> client.getAllTables(database))) {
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
        List<Identifier> results = new ArrayList<>();
        for (String table : hiveCatalog.clients().run(client -> client.getAllTables(database))) {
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
        List<String> errors = new ArrayList<>();
        for (Identifier identifier : identifiers) {
            Table hiveTable =
                    getTable(hiveCatalog, identifier.getDatabaseName(), identifier.getObjectName());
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
                .clients()
                .run(
                        client ->
                                client.getConfigValue(
                                        "hive.exec.default.partition.name",
                                        "__HIVE_DEFAULT_PARTITION__"));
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

        // check primary key
        hiveCatalog.clients().execute(client -> checkPrimaryKey(client, database, table));

        Table hiveTable = getTable(hiveCatalog, database, table);
        HiveCloneExtractor extractor = HiveCloneExtractor.getExtractor(hiveTable);
        List<FieldSchema> fields =
                extractor.extractSchema(hiveCatalog.clients(), hiveTable, database, table);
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
        Table sourceTable =
                getTable(hiveCatalog, identifier.getDatabaseName(), identifier.getTableName());
        return HiveCloneExtractor.getExtractor(sourceTable)
                .extractFiles(
                        hiveCatalog.options(),
                        hiveCatalog.clients(),
                        sourceTable,
                        hiveCatalog.fileIO(),
                        identifier,
                        partitionRowType,
                        defaultPartitionName,
                        predicate,
                        recursive);
    }

    // Legacy extractors may throw checked exceptions beyond the pool's TException.
    static <T> T runExtractor(
            ClientPool<IMetaStoreClient, TException> clients,
            ClientPool.Action<T, IMetaStoreClient, Exception> action)
            throws Exception {
        Either<Exception, T> result =
                clients.run(
                        client -> {
                            try {
                                return Either.right(action.run(client));
                            } catch (Exception e) {
                                return Either.left(e);
                            }
                        });
        if (result.isLeft()) {
            throw result.getLeft();
        }
        return result.getRight();
    }

    private static Table getTable(HiveCatalog hiveCatalog, String database, String table)
            throws TException, InterruptedException {
        return hiveCatalog.clients().run(client -> client.getTable(database, table));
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
