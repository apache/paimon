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

package org.apache.paimon.hive;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.PagedList;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.catalog.AbstractCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogLoader;
import org.apache.paimon.catalog.CatalogLockContext;
import org.apache.paimon.catalog.CatalogLockFactory;
import org.apache.paimon.catalog.CatalogUtils;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.PropertyChange;
import org.apache.paimon.catalog.TableMetadata;
import org.apache.paimon.client.ClientPool;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.cache.CachingFileIO;
import org.apache.paimon.hive.pool.CachedClientPool;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.options.OptionsUtils;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.CatalogTableType;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowPartitionComputer;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.PartitionPathUtils;
import org.apache.paimon.view.View;
import org.apache.paimon.view.ViewImpl;

import org.apache.paimon.shade.guava30.com.google.common.collect.Lists;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hive.common.FileUtils;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.TableType;
import org.apache.hadoop.hive.metastore.api.AlreadyExistsException;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.PartitionEventType;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.UnknownTableException;
import org.apache.hadoop.hive.metastore.api.hive_metastoreConstants;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.thrift.TException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.hadoop.hive.serde.serdeConstants.FIELD_DELIM;
import static org.apache.paimon.CoreOptions.DATA_FILE_PATH_DIRECTORY;
import static org.apache.paimon.CoreOptions.FILE_FORMAT;
import static org.apache.paimon.CoreOptions.PARTITION_EXPIRATION_TIME;
import static org.apache.paimon.CoreOptions.PATH;
import static org.apache.paimon.CoreOptions.TYPE;
import static org.apache.paimon.TableType.FORMAT_TABLE;
import static org.apache.paimon.catalog.CatalogUtils.checkNotBranch;
import static org.apache.paimon.catalog.CatalogUtils.checkNotSystemDatabase;
import static org.apache.paimon.catalog.CatalogUtils.checkNotSystemTable;
import static org.apache.paimon.catalog.CatalogUtils.isSystemDatabase;
import static org.apache.paimon.catalog.CatalogUtils.listPartitionsFromFileSystem;
import static org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH;
import static org.apache.paimon.format.csv.CsvOptions.FIELD_DELIMITER;
import static org.apache.paimon.hive.HiveCatalogOptions.ALTER_TABLE_CASCADE;
import static org.apache.paimon.hive.HiveCatalogOptions.HADOOP_CONF_DIR;
import static org.apache.paimon.hive.HiveCatalogOptions.HIVE_CONF_DIR;
import static org.apache.paimon.hive.HiveCatalogOptions.HIVE_SKIP_UPDATE_STATS;
import static org.apache.paimon.hive.HiveCatalogOptions.IDENTIFIER;
import static org.apache.paimon.hive.HiveCatalogOptions.LOCATION_IN_PROPERTIES;
import static org.apache.paimon.hive.HiveCatalogOptions.LOCK_ENABLED;
import static org.apache.paimon.hive.HiveCatalogOptions.LOCK_TYPE;
import static org.apache.paimon.hive.HiveTableUtils.tryToFormatSchema;
import static org.apache.paimon.options.CatalogOptions.CASE_SENSITIVE;
import static org.apache.paimon.options.CatalogOptions.FORMAT_TABLE_ENABLED;
import static org.apache.paimon.options.CatalogOptions.SYNC_ALL_PROPERTIES;
import static org.apache.paimon.options.CatalogOptions.TABLE_TYPE;
import static org.apache.paimon.options.OptionsUtils.convertToPropertiesPrefixKey;
import static org.apache.paimon.utils.HadoopUtils.addHadoopConfIfFound;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.StringUtils.isNullOrWhitespaceOnly;

/** A catalog implementation for Hive. */
public class HiveCatalog extends AbstractCatalog {

    private static final Logger LOG = LoggerFactory.getLogger(HiveCatalog.class);

    // Reserved properties
    public static final String TABLE_TYPE_PROP = "table_type";
    public static final String PAIMON_TABLE_IDENTIFIER = "PAIMON";

    // we don't include paimon-hive-connector as dependencies because it depends on
    // hive-exec
    private static final String INPUT_FORMAT_CLASS_NAME =
            "org.apache.paimon.hive.mapred.PaimonInputFormat";
    private static final String OUTPUT_FORMAT_CLASS_NAME =
            "org.apache.paimon.hive.mapred.PaimonOutputFormat";
    private static final String SERDE_CLASS_NAME = "org.apache.paimon.hive.PaimonSerDe";
    private static final String STORAGE_HANDLER_CLASS_NAME =
            "org.apache.paimon.hive.PaimonStorageHandler";
    private static final String HIVE_PREFIX = "hive.";
    public static final String HIVE_SITE_FILE = "hive-site.xml";
    private static final String HIVE_EXTERNAL_TABLE_PROP = "EXTERNAL";
    private static final int DEFAULT_TABLE_BATCH_SIZE = 300;
    private static final String HIVE_LAST_UPDATE_TIME_PROP = "transient_lastDdlTime";
    // hive default field delimiter is '\u0001'
    public static final String HIVE_FIELD_DELIM_DEFAULT = "\u0001";

    private final HiveConf hiveConf;
    private final String clientClassName;
    private final Options options;
    private volatile ClientPool<IMetaStoreClient, TException> clients;
    private final String warehouse;

    private final LocationHelper locationHelper;

    public HiveCatalog(FileIO fileIO, HiveConf hiveConf, String clientClassName, String warehouse) {
        this(fileIO, hiveConf, clientClassName, CatalogContext.create(new Options()), warehouse);
    }

    public HiveCatalog(
            FileIO fileIO,
            HiveConf hiveConf,
            String clientClassName,
            CatalogContext context,
            String warehouse) {
        super(fileIO, context);
        this.hiveConf = hiveConf;
        this.clientClassName = clientClassName;
        this.options = context.options();
        this.warehouse = warehouse;

        boolean needLocationInProperties =
                hiveConf.getBoolean(
                        LOCATION_IN_PROPERTIES.key(), LOCATION_IN_PROPERTIES.defaultValue());
        if (needLocationInProperties) {
            locationHelper = new TBPropertiesLocationHelper();
        } else {
            // set the warehouse location to the hiveConf
            hiveConf.set("hive.metastore.warehouse.dir", warehouse);
            locationHelper = new StorageLocationHelper();
        }
    }

    private ClientPool<IMetaStoreClient, TException> clients() {
        ClientPool<IMetaStoreClient, TException> local = clients;
        if (local == null) {
            synchronized (this) {
                local = clients;
                if (local == null) {
                    local = new CachedClientPool(hiveConf, options, clientClassName);
                    clients = local;
                }
            }
        }
        return local;
    }

    private boolean formatTableDisabled() {
        return !options.get(FORMAT_TABLE_ENABLED);
    }

    @Override
    public Optional<CatalogLockFactory> lockFactory() {
        if (!lockEnabled()) {
            return Optional.empty();
        }
        String type = options.get(LOCK_TYPE);
        return type == null ? defaultLockFactory() : Optional.of(CatalogLockFactory.discover(type));
    }

    @Override
    protected boolean lockEnabled() {
        return options.getOptional(LOCK_ENABLED).orElse(fileIO.isObjectStore());
    }

    @Override
    public Optional<CatalogLockFactory> defaultLockFactory() {
        return Optional.of(new HiveCatalogLockFactory());
    }

    @Override
    public Optional<CatalogLockContext> lockContext() {
        return Optional.of(
                new HiveCatalogLockContext(
                        new SerializableHiveConf(hiveConf), clientClassName, options));
    }

    @Override
    protected FileIO fileIO(Path path) {
        try {
            return FileIO.get(path, context);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public Path getTableLocation(Identifier identifier) {
        Table table = null;
        try {
            table = getHmsTable(identifier);
        } catch (TableNotExistException ignored) {
        }
        return getTableLocation(identifier, table);
    }

    private Pair<Path, Boolean> initialTableLocation(
            Map<String, String> tableOptions, Identifier identifier) {
        boolean externalTable;
        Path location;
        if (tableOptions.containsKey(CoreOptions.PATH.key())) {
            externalTable = true;
            // A `LOCATION '/path'` without a scheme must resolve against the default filesystem;
            // otherwise FileIO#get treats it as local and the schema files land on the driver's
            // disk on a cluster.
            location = resolveLocationScheme(new Path(tableOptions.get(CoreOptions.PATH.key())));
        } else {
            externalTable = usingExternalTable(tableOptions);
            location = getTableLocation(identifier, null);
        }
        return Pair.of(location, externalTable);
    }

    /**
     * Returns a location whose scheme is explicitly resolved. A {@code CREATE TABLE ... LOCATION
     * '/path'} carries no scheme, and {@link FileIO#get(Path, CatalogContext)} treats a schemeless
     * path as a local one - so on a cluster the schema files would be written to the driver's local
     * filesystem instead of the configured default filesystem, and the table would be created
     * against a location no other engine can read.
     */
    private Path resolveLocationScheme(Path location) {
        if (location.toUri().getScheme() != null) {
            return location;
        }
        return new Path(FileSystem.getDefaultUri(hiveConf).toString(), location);
    }

    private Path getTableLocation(Identifier identifier, @Nullable Table table) {
        try {
            String databaseName = identifier.getDatabaseName();
            String tableName = identifier.getTableName();
            Optional<Path> tablePath =
                    clients()
                            .run(
                                    client -> {
                                        if (table != null) {
                                            String location =
                                                    locationHelper.getTableLocation(table);
                                            if (location != null) {
                                                return Optional.of(new Path(location));
                                            }
                                        } else {
                                            // If the table does not exist,
                                            // we should use the database path to generate the table
                                            // path.
                                            String dbLocation =
                                                    locationHelper.getDatabaseLocation(
                                                            client.getDatabase(databaseName));
                                            if (dbLocation != null) {
                                                return Optional.of(new Path(dbLocation, tableName));
                                            }
                                        }
                                        return Optional.empty();
                                    });
            return tablePath.orElse(super.getTableLocation(identifier));
        } catch (TException e) {
            throw new RuntimeException("Can not get table " + identifier + " from metastore.", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(
                    "Interrupted in call to getDataTableLocation " + identifier, e);
        }
    }

    @Override
    public List<String> listDatabases() {
        try {
            return clients().run(IMetaStoreClient::getAllDatabases);
        } catch (TException e) {
            throw new RuntimeException("Failed to list all databases", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in call to listDatabases", e);
        }
    }

    @Override
    protected boolean tableExists(Identifier identifier) {
        try {
            boolean inHms =
                    clients()
                            .run(
                                    client ->
                                            client.tableExists(
                                                    identifier.getDatabaseName(),
                                                    identifier.getTableName()));
            if (inHms) {
                return true;
            }
            // The table location is derived from the database location, which cannot be
            // resolved when the database does not exist.
            if (!databaseExists(identifier.getDatabaseName())) {
                return false;
            }
            return super.tableExists(identifier);
        } catch (TException e) {
            throw new RuntimeException(
                    "Cannot determine if table " + identifier.getFullName() + " exists.", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(
                    "Interrupted in call to tableExists " + identifier.getFullName(), e);
        }
    }

    private boolean databaseExists(String databaseName) {
        try {
            getDatabase(databaseName);
            return true;
        } catch (DatabaseNotExistException e) {
            return false;
        }
    }

    @Override
    protected void createDatabaseImpl(String name, Map<String, String> properties) {
        try {
            Database database = convertToHiveDatabase(name, properties);
            Path databasePath =
                    database.getLocationUri() == null
                            ? newDatabasePath(name)
                            : new Path(database.getLocationUri());
            locationHelper.createPathIfRequired(databasePath, fileIO(databasePath));
            locationHelper.specifyDatabaseLocation(databasePath, database);
            clients().execute(client -> client.createDatabase(database));
        } catch (TException | IOException e) {
            throw new RuntimeException("Failed to create database " + name, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in call to createDatabase " + name, e);
        }
    }

    private Database convertToHiveDatabase(String name, Map<String, String> properties) {
        Database database = new Database();
        database.setName(name);
        Map<String, String> parameter = new HashMap<>();
        properties.forEach(
                (key, value) -> {
                    if (key.equals(COMMENT_PROP)) {
                        database.setDescription(value);
                    } else if (key.equals(OWNER_PROP)) {
                        database.setOwnerName(value);
                    } else if (key.equals(DB_LOCATION_PROP)) {
                        database.setLocationUri(value);
                    } else if (value != null) {
                        parameter.put(key, value);
                    }
                });
        database.setParameters(parameter);
        return database;
    }

    @Override
    public org.apache.paimon.catalog.Database getDatabaseImpl(String name)
            throws DatabaseNotExistException {
        try {
            Database database = clients().run(client -> client.getDatabase(name));
            Map<String, String> options = new HashMap<>(database.getParameters());
            if (database.getDescription() != null) {
                options.put(COMMENT_PROP, database.getDescription());
            }
            if (database.getOwnerName() != null) {
                options.put(OWNER_PROP, database.getOwnerName());
            }
            if (database.getLocationUri() != null) {
                options.put(DB_LOCATION_PROP, database.getLocationUri());
            }
            return org.apache.paimon.catalog.Database.of(name, options, database.getDescription());
        } catch (NoSuchObjectException e) {
            throw new DatabaseNotExistException(name);
        } catch (TException e) {
            throw new RuntimeException(
                    String.format("Failed to get database %s properties", name), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in call to loadDatabaseProperties " + name, e);
        }
    }

    @Override
    public boolean supportsPartitionModification() {
        return true;
    }

    private boolean metastorePartitioned(TableSchema schema) {
        CoreOptions options = CoreOptions.fromMap(schema.options());
        return (!schema.partitionKeys().isEmpty() && options.partitionedTableInMetastore())
                || options.tagToPartitionField() != null;
    }

    @Override
    public void createPartitions(Identifier identifier, List<Map<String, String>> partitions)
            throws TableNotExistException {
        Identifier tableIdentifier =
                Identifier.create(identifier.getDatabaseName(), identifier.getTableName());
        Table hmsTable = getHmsTable(tableIdentifier);
        TableSchema schema = loadTableSchema(tableIdentifier, hmsTable);
        if (!metastorePartitioned(schema)) {
            LOG.info("partition create: not metastorePartitioned");
            return;
        }
        createPartitionsUtil(
                identifier,
                partitions,
                new CoreOptions(schema.options()).formatTablePartitionOnlyValueInPath(),
                hmsTable);
    }

    public void createPartitionsUtil(
            Identifier identifier,
            List<Map<String, String>> partitions,
            boolean partitionOnlyValueInPath)
            throws TableNotExistException {
        Table hmsTable = getHmsTable(identifier);
        createPartitionsUtil(identifier, partitions, partitionOnlyValueInPath, hmsTable);
    }

    private void createPartitionsUtil(
            Identifier tableIdentifier,
            List<Map<String, String>> partitions,
            boolean partitionOnlyValueInPath,
            Table hmsTable)
            throws TableNotExistException {
        int currentTime = (int) (System.currentTimeMillis() / 1000);
        StorageDescriptor sd = hmsTable.getSd();
        String dataFilePath = getDataFilePath(tableIdentifier, hmsTable);
        List<String> partitionKeys =
                hmsTable.getPartitionKeys().stream()
                        .map(FieldSchema::getName)
                        .collect(Collectors.toList());
        List<Partition> hivePartitions = new ArrayList<>();
        for (Map<String, String> spec : partitions) {
            Map<String, String> partitionSpec = orderByPartitionKeys(partitionKeys, spec);
            Partition hivePartition = new Partition();
            StorageDescriptor newSd = new StorageDescriptor(sd);
            hivePartition.setDbName(tableIdentifier.getDatabaseName());
            hivePartition.setTableName(tableIdentifier.getTableName());
            hivePartition.setValues(new ArrayList<>(partitionSpec.values()));
            hivePartition.setSd(newSd);
            hivePartition.setCreateTime(currentTime);
            hivePartition.setLastAccessTime(currentTime);
            String partitionLocation =
                    getPartitionLocation(dataFilePath, partitionSpec, partitionOnlyValueInPath);
            locationHelper.specifyPartitionLocation(hivePartition, partitionLocation);
            hivePartitions.add(hivePartition);
        }
        try {
            clients().execute(client -> client.add_partitions(hivePartitions, true, false));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void dropPartitions(Identifier identifier, List<Map<String, String>> partitions)
            throws TableNotExistException {
        TableSchema schema = this.loadTableSchema(identifier);
        boolean tagToPart = CoreOptions.fromMap(schema.options()).tagToPartitionField() != null;
        boolean metastorePartitioned = metastorePartitioned(schema);
        if (metastorePartitioned) {
            dropPartitionsFromMetastore(
                    identifier,
                    tagToPart
                            ? partitions
                            : removePartitionsStillInUse(identifier, partitions, false),
                    schema);
        }
        if (!tagToPart) {
            super.dropPartitions(identifier, partitions);
            if (metastorePartitioned) {
                dropDonePartitions(identifier, partitions, schema);
            }
        }
    }

    private void dropDonePartitions(
            Identifier identifier, List<Map<String, String>> partitions, TableSchema schema)
            throws TableNotExistException {
        List<Map<String, String>> donePartitions = new ArrayList<>(partitions.size());
        String lastKey = schema.partitionKeys().get(schema.partitionKeys().size() - 1);
        for (Map<String, String> partition : partitions) {
            Map<String, String> donePartition = new LinkedHashMap<>(partition);
            donePartition.put(lastKey, partition.get(lastKey) + ".done");
            donePartitions.add(donePartition);
        }

        // HMS partition names are shared by all branches. A marker is still needed if a branch
        // owns its ordinary partition or a real STRING partition with the same literal spec.
        Set<Map<String, String>> specsToCheck = new HashSet<>(partitions);
        specsToCheck.addAll(donePartitions);
        Set<Map<String, String>> removable =
                new HashSet<>(
                        removePartitionsStillInUse(
                                identifier, new ArrayList<>(specsToCheck), true));
        List<Map<String, String>> markersToDrop = new ArrayList<>();
        for (int i = 0; i < partitions.size(); i++) {
            if (removable.contains(partitions.get(i))
                    && removable.contains(donePartitions.get(i))) {
                markersToDrop.add(donePartitions.get(i));
            }
        }
        dropPartitionsFromMetastore(identifier, markersToDrop, schema);
    }

    private void dropPartitionsFromMetastore(
            Identifier identifier, List<Map<String, String>> partitions, TableSchema schema) {
        for (Map<String, String> part : partitions) {
            List<String> partitionValues =
                    new ArrayList<>(orderByPartitionKeys(schema.partitionKeys(), part).values());
            try {
                clients()
                        .execute(
                                client ->
                                        client.dropPartition(
                                                identifier.getDatabaseName(),
                                                identifier.getTableName(),
                                                partitionValues,
                                                false));
            } catch (NoSuchObjectException e) {
                // do nothing if the partition not exists
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    private String getDataFilePath(Identifier tableIdentifier, Table hmsTable) {
        String tableLocation = getTableLocation(tableIdentifier, hmsTable).toString();
        return hmsTable.getParameters().containsKey(DATA_FILE_PATH_DIRECTORY.key())
                ? tableLocation
                        + Path.SEPARATOR
                        + hmsTable.getParameters().get(DATA_FILE_PATH_DIRECTORY.key())
                : tableLocation;
    }

    private String getPartitionLocation(
            String dataFilePath, Map<String, String> partitionSpec, boolean onlyValue) {
        return dataFilePath
                + Path.SEPARATOR
                + PartitionPathUtils.generatePartitionPathUtil(
                        new LinkedHashMap<>(partitionSpec), onlyValue);
    }

    /**
     * Hive metastore matches partition values to partition keys by position, so reorder the spec by
     * the partition keys. The spec is returned unchanged if its keys differ from them.
     */
    private static Map<String, String> orderByPartitionKeys(
            List<String> partitionKeys, Map<String, String> spec) {
        if (partitionKeys.size() != spec.size() || !spec.keySet().containsAll(partitionKeys)) {
            return spec;
        }
        Map<String, String> ordered = new LinkedHashMap<>();
        for (String key : partitionKeys) {
            ordered.put(key, spec.get(key));
        }
        return ordered;
    }

    @Override
    public void alterPartitions(Identifier identifier, List<PartitionStatistics> partitions)
            throws TableNotExistException {
        TableSchema tableSchema = this.loadTableSchema(identifier);
        if (!tableSchema.partitionKeys().isEmpty()
                && new CoreOptions(tableSchema.options()).partitionedTableInMetastore()) {
            for (List<PartitionStatistics> batch :
                    Lists.partition(partitions, getBatchGetTableSize())) {
                try {
                    clients()
                            .execute(
                                    client ->
                                            alterPartitionStatistics(
                                                    client,
                                                    identifier,
                                                    tableSchema.partitionKeys(),
                                                    batch));
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        }
    }

    private static void alterPartitionStatistics(
            IMetaStoreClient client,
            Identifier identifier,
            List<String> keys,
            List<PartitionStatistics> batch)
            throws TException {
        String database = identifier.getDatabaseName();
        String table = identifier.getTableName();
        Map<List<String>, PartitionStatistics> byValues = new LinkedHashMap<>();
        for (PartitionStatistics statistics : batch) {
            List<String> values =
                    keys.stream().map(statistics.spec()::get).collect(Collectors.toList());
            byValues.put(values, statistics);
        }
        List<String> names =
                byValues.keySet().stream()
                        .map(values -> FileUtils.makePartName(keys, values))
                        .collect(Collectors.toList());

        // HMS may omit missing partitions and return the others in any order.
        List<Partition> existing = client.getPartitionsByNames(database, table, names);
        for (Partition partition : existing) {
            PartitionStatistics statistics = byValues.get(partition.getValues());
            long seconds = statistics.lastFileCreationTime() / 1000;
            partition.setLastAccessTime((int) seconds);
            Map<String, String> parameters = partition.getParameters();
            parameters.put(NUM_FILES_PROP, String.valueOf(statistics.fileCount()));
            parameters.put(TOTAL_SIZE_PROP, String.valueOf(statistics.fileSizeInBytes()));
            parameters.put(NUM_ROWS_PROP, String.valueOf(statistics.recordCount()));
            parameters.put(LAST_UPDATE_TIME_PROP, String.valueOf(seconds));
            parameters.put(TOTAL_BUCKETS, String.valueOf(statistics.totalBuckets()));
            parameters.put(HIVE_LAST_UPDATE_TIME_PROP, String.valueOf(seconds));
        }
        if (!existing.isEmpty()) {
            client.alter_partitions(database, table, existing);
        }
    }

    @Override
    public void markDonePartitions(Identifier identifier, List<Map<String, String>> partitions)
            throws TableNotExistException {
        try {
            clients()
                    .execute(
                            client -> {
                                for (Map<String, String> partition : partitions) {
                                    client.markPartitionForEvent(
                                            identifier.getDatabaseName(),
                                            identifier.getTableName(),
                                            partition,
                                            PartitionEventType.LOAD_DONE);
                                }
                            });
        } catch (NoSuchObjectException e) {
            // do nothing if the partition not exists
        } catch (UnknownTableException e) {
            throw new TableNotExistException(identifier);
        } catch (TException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public List<org.apache.paimon.partition.Partition> listPartitions(Identifier identifier)
            throws TableNotExistException {
        FileStoreTable table = (FileStoreTable) getTable(identifier);
        CoreOptions coreOptions = table.coreOptions();
        String tagToPartitionField = coreOptions.tagToPartitionField();
        List<org.apache.paimon.partition.Partition> partitions;
        if (tagToPartitionField != null) {
            try {
                List<Partition> hivePartitions = listPartitionsFromHms(identifier);
                partitions =
                        hivePartitions.stream()
                                .map(
                                        part -> {
                                            Map<String, String> parameters = part.getParameters();
                                            long recordCount =
                                                    Long.parseLong(
                                                            parameters.getOrDefault(
                                                                    NUM_ROWS_PROP, "1"));
                                            long fileSizeInBytes =
                                                    Long.parseLong(
                                                            parameters.getOrDefault(
                                                                    TOTAL_SIZE_PROP, "1"));
                                            long fileCount =
                                                    Long.parseLong(
                                                            parameters.getOrDefault(
                                                                    NUM_FILES_PROP, "1"));
                                            long lastFileCreationTime =
                                                    Long.parseLong(
                                                            parameters.getOrDefault(
                                                                    LAST_UPDATE_TIME_PROP,
                                                                    System.currentTimeMillis()
                                                                            + ""));
                                            int totalBuckets =
                                                    Integer.parseInt(
                                                            parameters.getOrDefault(
                                                                    TOTAL_BUCKETS, "0"));
                                            return new org.apache.paimon.partition.Partition(
                                                    Collections.singletonMap(
                                                            tagToPartitionField,
                                                            part.getValues().get(0)),
                                                    recordCount,
                                                    fileSizeInBytes,
                                                    fileCount,
                                                    lastFileCreationTime,
                                                    totalBuckets,
                                                    false);
                                        })
                                .collect(Collectors.toList());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        } else {
            partitions = listPartitionsFromFileSystem(table);
        }

        if (coreOptions.partitionedTableInMetastore()
                && coreOptions
                        .partitionMarkDoneActions()
                        .contains(CoreOptions.PartitionMarkDoneAction.MARK_EVENT)) {
            return withDoneStatus(identifier, partitions);
        }
        return partitions;
    }

    private List<org.apache.paimon.partition.Partition> withDoneStatus(
            Identifier identifier, List<org.apache.paimon.partition.Partition> partitions)
            throws TableNotExistException {
        try {
            return clients()
                    .run(
                            client -> {
                                List<org.apache.paimon.partition.Partition> result =
                                        new ArrayList<>(partitions.size());
                                for (org.apache.paimon.partition.Partition partition : partitions) {
                                    boolean done =
                                            client.isPartitionMarkedForEvent(
                                                    identifier.getDatabaseName(),
                                                    identifier.getTableName(),
                                                    partition.spec(),
                                                    PartitionEventType.LOAD_DONE);
                                    result.add(copyWithDone(partition, done));
                                }
                                return result;
                            });
        } catch (UnknownTableException e) {
            throw new TableNotExistException(identifier);
        } catch (TException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    private org.apache.paimon.partition.Partition copyWithDone(
            org.apache.paimon.partition.Partition partition, boolean done) {
        return new org.apache.paimon.partition.Partition(
                partition.spec(),
                partition.recordCount(),
                partition.fileSizeInBytes(),
                partition.fileCount(),
                partition.lastFileCreationTime(),
                partition.totalBuckets(),
                done,
                partition.createdAt(),
                partition.createdBy(),
                partition.updatedAt(),
                partition.updatedBy(),
                partition.options());
    }

    @VisibleForTesting
    public List<Partition> listPartitionsFromHms(Identifier identifier)
            throws TException, InterruptedException {
        return clients()
                .run(
                        client ->
                                client.listPartitions(
                                        identifier.getDatabaseName(),
                                        identifier.getTableName(),
                                        Short.MAX_VALUE));
    }

    private List<Map<String, String>> removePartitionsStillInUse(
            Identifier identifier, List<Map<String, String>> inputs, boolean syntheticPartitions)
            throws TableNotExistException {
        FileStoreTable mainTable =
                (FileStoreTable)
                        getTable(
                                new Identifier(
                                        identifier.getDatabaseName(), identifier.getTableName()));

        List<String> branchNames = new ArrayList<>(mainTable.branchManager().branches());
        branchNames.add(DEFAULT_MAIN_BRANCH);

        Set<Map<String, String>> inputsToRemove = new HashSet<>(inputs);
        for (String branchName : branchNames) {
            // Ordinary partitions are checked before their data is dropped. Marker cleanup runs
            // afterwards and must also protect real, colliding partitions on the current branch.
            if (!syntheticPartitions && branchName.equals(identifier.getBranchNameOrDefault())) {
                continue;
            }

            Optional<TableSchema> branchSchema =
                    tableSchemaInFileSystem(mainTable.location(), branchName);
            if (!branchSchema.isPresent()) {
                continue;
            }

            FileStoreTable branchTable = branchTableForPartitionExistence(mainTable, branchName);
            InternalRowPartitionComputer partitionComputer =
                    new InternalRowPartitionComputer(
                            branchTable.coreOptions().partitionDefaultName(),
                            branchTable.rowType().project(branchTable.partitionKeys()),
                            branchTable.partitionKeys().toArray(new String[0]),
                            branchTable.coreOptions().legacyPartitionName());
            // Ownership depends on the latest physical snapshot. A table batch scan may instead
            // follow persisted query selectors such as scan.snapshot-id or scan.tag-name.
            FileStoreScan scan = branchTable.store().newScan();
            if (!syntheticPartitions) {
                scan.withPartitionsFilter(new ArrayList<>(inputsToRemove));
            }
            // Synthetic values need not fit the partition type. Compare their literal specs with
            // actual branch partitions, including real STRING values that collide with markers.
            scan.listPartitions().stream()
                    .map(partitionComputer::generatePartValues)
                    .forEach(inputsToRemove::remove);
        }

        return new ArrayList<>(inputsToRemove);
    }

    /**
     * Returns the physical table of {@code branchName} without fallback read.
     *
     * <p>{@link FallbackReadFileStoreTable#switchToBranch(String)} keeps the original fallback
     * (snapshot/delta for chain tables). Listing partitions through that scan would treat fallback
     * data as still present on the target branch, so Hive metastore partitions would never be
     * dropped.
     */
    private FileStoreTable branchTableForPartitionExistence(
            FileStoreTable table, String branchName) {
        FileStoreTable branchTable = table.switchToBranch(branchName);
        if (branchTable instanceof FallbackReadFileStoreTable) {
            return ((FallbackReadFileStoreTable) branchTable).wrapped();
        }
        return branchTable;
    }

    @Override
    protected void dropDatabaseImpl(String name) {
        try {
            Database database = clients().run(client -> client.getDatabase(name));
            Path location = new Path(locationHelper.getDatabaseLocation(database));
            locationHelper.dropPathIfRequired(location, fileIO(location));
            clients().execute(client -> client.dropDatabase(name, true, false, true));
        } catch (TException | IOException e) {
            throw new RuntimeException("Failed to drop database " + name, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in call to dropDatabase " + name, e);
        }
    }

    @Override
    protected void alterDatabaseImpl(String name, List<PropertyChange> changes) {
        try {
            Database database = clients().run(client -> client.getDatabase(name));
            Map<String, String> parameter = new HashMap<>(database.getParameters());
            Pair<Map<String, String>, Set<String>> setPropertiesToRemoveKeys =
                    PropertyChange.getSetPropertiesToRemoveKeys(changes);
            Map<String, String> setProperties = setPropertiesToRemoveKeys.getLeft();
            Set<String> removeKeys = setPropertiesToRemoveKeys.getRight();
            if (!setProperties.isEmpty()) {
                parameter.putAll(setProperties);
            }
            if (!removeKeys.isEmpty()) {
                parameter.keySet().removeAll(removeKeys);
            }
            Database alterDatabase = convertToHiveDatabase(name, parameter);
            clients().execute(client -> client.alterDatabase(name, alterDatabase));
        } catch (TException e) {
            throw new RuntimeException("Failed to alter database " + name, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in call to alterDatabase " + name, e);
        }
    }

    @Override
    protected List<String> listTablesImpl(String databaseName) {
        try {
            List<String> tableNames = clients().run(client -> client.getAllTables(databaseName));
            int batchSize = getBatchGetTableSize();
            List<Table> hmsTables =
                    Lists.partition(tableNames, batchSize).stream()
                            .flatMap(
                                    batchTableNames -> {
                                        try {
                                            return clients()
                                                    .run(
                                                            client ->
                                                                    client.getTableObjectsByName(
                                                                            databaseName,
                                                                            batchTableNames))
                                                    .stream();
                                        } catch (TException e) {
                                            throw new RuntimeException(
                                                    "Failed to getTableObjectsByName in database "
                                                            + databaseName,
                                                    e);
                                        } catch (InterruptedException e) {
                                            Thread.currentThread().interrupt();
                                            throw new RuntimeException(
                                                    "Interrupted in call to getTableObjectsByName "
                                                            + databaseName,
                                                    e);
                                        }
                                    })
                            .collect(Collectors.toList());

            List<String> result = new ArrayList<>(hmsTables.size());
            for (Table table : hmsTables) {
                if (isPaimonTable(table) || (!formatTableDisabled() && isFormatTable(table))) {
                    result.add(table.getTableName());
                }
            }
            return result;
        } catch (TException e) {
            throw new RuntimeException("Failed to list all tables in database " + databaseName, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in call to listTables " + databaseName, e);
        }
    }

    @Override
    public org.apache.paimon.table.Table getTable(Identifier identifier)
            throws TableNotExistException {
        return CatalogUtils.loadTable(
                this,
                identifier,
                this::fileIOForTable,
                this::fileIOForTable,
                this::loadTableMetadata,
                lockFactory().orElse(null),
                lockContext().orElse(null),
                context,
                false);
    }

    private FileIO fileIOForTable(Path path) {
        // Even a managed Hive table can inherit a different file system from its database.
        return CachingFileIO.wrapWithCachingIfNeeded(fileIO(path), context, cacheManager);
    }

    @Override
    protected TableMetadata loadTableMetadata(Identifier identifier) throws TableNotExistException {
        return loadTableMetadata(identifier, getHmsTable(identifier));
    }

    private TableMetadata loadTableMetadata(Identifier identifier, Table table)
            throws TableNotExistException {
        return new TableMetadata(
                loadTableSchema(identifier, table),
                isExternalTable(table),
                identifier.getFullName() + "." + table.getCreateTime());
    }

    @Override
    public TableSchema loadTableSchema(Identifier identifier) throws TableNotExistException {
        Table table = getHmsTable(identifier);
        return loadTableSchema(identifier, table);
    }

    private TableSchema loadTableSchema(Identifier identifier, Table table)
            throws TableNotExistException {
        if (isPaimonTable(table)) {
            return tableSchemaInFileSystem(
                            getTableLocation(identifier, table),
                            identifier.getBranchNameOrDefault())
                    .orElseThrow(() -> new TableNotExistException(identifier));
        }

        if (!formatTableDisabled()) {
            try {
                Schema schema = tryToFormatSchema(table);
                return TableSchema.create(0, schema);
            } catch (UnsupportedOperationException ignored) {
            }
        }

        throw new TableNotExistException(identifier);
    }

    @Override
    public View getView(Identifier identifier) throws ViewNotExistException {
        Table table;
        try {
            table = getHmsTable(identifier);
        } catch (TableNotExistException e) {
            throw new ViewNotExistException(identifier);
        }

        if (!isView(table)) {
            throw new ViewNotExistException(identifier);
        }

        RowType rowType = HiveTableUtils.createRowType(table);
        Map<String, String> options = new HashMap<>(table.getParameters());
        String comment = options.remove(COMMENT_PROP);
        return new ViewImpl(
                identifier,
                rowType.getFields(),
                table.getViewExpandedText(),
                Collections.emptyMap(),
                comment,
                options);
    }

    @Override
    public void createView(Identifier identifier, View view, boolean ignoreIfExists)
            throws ViewAlreadyExistException, DatabaseNotExistException {
        getDatabase(identifier.getDatabaseName());

        try {
            getView(identifier);
            if (ignoreIfExists) {
                return;
            }
            throw new ViewAlreadyExistException(identifier);
        } catch (ViewNotExistException ignored) {
        }

        Table hiveTable =
                org.apache.hadoop.hive.ql.metadata.Table.getEmptyTable(
                        identifier.getDatabaseName(), identifier.getObjectName());

        Map<String, String> properties = new HashMap<>(view.options());
        // Table comment
        if (view.comment().isPresent()) {
            properties.put(COMMENT_PROP, view.comment().get());
        }
        hiveTable.setParameters(properties);
        hiveTable.setPartitionKeys(new ArrayList<>());
        hiveTable.setViewOriginalText(view.query());
        hiveTable.setViewExpandedText(view.query());
        hiveTable.setTableType(TableType.VIRTUAL_VIEW.name());

        StorageDescriptor sd = hiveTable.getSd();
        List<FieldSchema> columns =
                view.rowType().getFields().stream()
                        .map(this::convertToColumnFieldSchema)
                        .collect(Collectors.toList());
        sd.setCols(columns);

        try {
            clients().execute(client -> client.createTable(hiveTable));
        } catch (Exception e) {
            // we don't need to delete directories since HMS will roll back db and fs if failed.
            throw new RuntimeException("Failed to create table " + identifier.getFullName(), e);
        }
    }

    @Override
    public void dropView(Identifier identifier, boolean ignoreIfNotExists)
            throws ViewNotExistException {
        try {
            getView(identifier);
        } catch (ViewNotExistException e) {
            if (ignoreIfNotExists) {
                return;
            }
            throw e;
        }

        try {
            clients()
                    .execute(
                            client ->
                                    client.dropTable(
                                            identifier.getDatabaseName(),
                                            identifier.getTableName(),
                                            false,
                                            false,
                                            false));
        } catch (TException e) {
            throw new RuntimeException("Failed to drop view " + identifier.getFullName(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(
                    "Interrupted in call to drop view " + identifier.getFullName(), e);
        }
    }

    @Override
    public List<String> listViews(String databaseName) throws DatabaseNotExistException {
        if (isSystemDatabase(databaseName)) {
            return Collections.emptyList();
        }
        getDatabase(databaseName);

        try {
            return clients()
                    .run(client -> client.getTables(databaseName, "*", TableType.VIRTUAL_VIEW));
        } catch (TException e) {
            throw new RuntimeException("Failed to list views in database " + databaseName, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in call to getTables " + databaseName, e);
        }
    }

    @Override
    public PagedList<String> listViewsPaged(
            String databaseName,
            @Nullable Integer maxResults,
            @Nullable String pageToken,
            @Nullable String viewNamePattern)
            throws DatabaseNotExistException {
        CatalogUtils.validateNamePattern(this, viewNamePattern);
        return new PagedList<>(listViews(databaseName), null);
    }

    @Override
    public PagedList<View> listViewDetailsPaged(
            String databaseName, Integer maxResults, String pageToken, String viewNamePattern)
            throws DatabaseNotExistException {
        CatalogUtils.validateNamePattern(this, viewNamePattern);
        if (isSystemDatabase(databaseName)) {
            return new PagedList<>(Collections.emptyList(), null);
        }
        getDatabase(databaseName);

        PagedList<String> pagedViewNames =
                listViewsPaged(databaseName, maxResults, pageToken, viewNamePattern);
        return new PagedList<>(
                pagedViewNames.getElements().stream()
                        .map(
                                viewName -> {
                                    try {
                                        return getView(Identifier.create(databaseName, viewName));
                                    } catch (ViewNotExistException ignored) {
                                        LOG.warn(
                                                "view {}.{} does not exist",
                                                databaseName,
                                                viewName);
                                        return null;
                                    }
                                })
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList()),
                pagedViewNames.getNextPageToken());
    }

    @Override
    public void renameView(Identifier fromView, Identifier toView, boolean ignoreIfNotExists)
            throws ViewNotExistException, ViewAlreadyExistException {
        try {
            getView(fromView);
        } catch (ViewNotExistException e) {
            if (ignoreIfNotExists) {
                return;
            }
            throw new ViewNotExistException(fromView);
        }

        try {
            getView(toView);
            throw new ViewAlreadyExistException(toView);
        } catch (ViewNotExistException ignored) {
        }

        renameHiveTable(fromView, toView);
    }

    @Override
    public void createFormatTable(Identifier identifier, Schema schema) {
        if (formatTableDisabled()) {
            throw new UnsupportedOperationException(
                    "Format table is not enabled for " + identifier);
        }
        List<DataField> fields = schema.fields();
        List<String> partitionKeys = schema.partitionKeys();
        List<String> primaryKeys = schema.primaryKeys();
        Map<String, String> options = schema.options();
        int highestFieldId = RowType.currentHighestFieldId(fields);
        TableSchema newSchema =
                new TableSchema(
                        0,
                        fields,
                        highestFieldId,
                        partitionKeys,
                        primaryKeys,
                        options,
                        schema.comment());
        try {
            Pair<Path, Boolean> pair = initialTableLocation(schema.options(), identifier);
            Path location = pair.getLeft();
            boolean externalTable = pair.getRight();
            Table hiveTable = createHiveFormatTable(identifier, newSchema, location, externalTable);
            clients().execute(client -> client.createTable(hiveTable));
        } catch (Exception e) {
            // we don't need to delete directories since HMS will roll back db and fs if failed.
            throw new RuntimeException("Failed to create table " + identifier.getFullName(), e);
        }
    }

    @Override
    public void createObjectTable(Identifier identifier, Schema schema) {
        Pair<Path, Boolean> pair = initialTableLocation(schema.options(), identifier);
        Path location = pair.getLeft();
        boolean externalTable = pair.getRight();
        schema.options().putIfAbsent(PATH.key(), location.toString());
        Schema objectSchema = buildObjectTableSchema(schema);
        TableSchema newSchema = TableSchema.create(0, objectSchema);

        try {
            // Create schema directory and write schema file via SchemaManager.commit()
            FileIO tableFileIO = fileIO(location);
            tableFileIO.mkdirs(location);
            boolean committed =
                    runWithLock(
                            identifier,
                            () -> schemaManager(identifier, location).commit(newSchema));
            if (!committed) {
                throw new RuntimeException(
                        "Failed to commit schema for object table " + identifier);
            }

            // Create HMS table
            Table hiveTable = createHiveTable(identifier, newSchema, location, externalTable);
            clients().execute(client -> client.createTable(hiveTable));
        } catch (Exception e) {
            if (!externalTable) {
                try {
                    fileIO(location).deleteDirectoryQuietly(location);
                } catch (Exception ee) {
                    LOG.error("Delete directory[{}] fail for table {}", location, identifier, ee);
                }
            }
            throw new RuntimeException("Failed to create table " + identifier.getFullName(), e);
        }
    }

    private boolean usingExternalTable(Map<String, String> tableOptions) {
        CatalogTableType tableType =
                OptionsUtils.convertToEnum(
                        hiveConf.get(TABLE_TYPE.key(), CatalogTableType.MANAGED.toString()),
                        CatalogTableType.class);

        String externalPropValue =
                tableOptions.getOrDefault(
                        HIVE_EXTERNAL_TABLE_PROP.toLowerCase(Locale.ROOT),
                        tableOptions.get(HIVE_EXTERNAL_TABLE_PROP.toUpperCase(Locale.ROOT)));
        return CatalogTableType.EXTERNAL.equals(tableType)
                || "TRUE".equalsIgnoreCase(externalPropValue);
    }

    @Override
    protected void dropTableImpl(Identifier identifier, List<Path> externalPaths) {
        try {
            boolean externalTable = isExternalTable(getHmsTable(identifier));
            clients()
                    .execute(
                            client ->
                                    client.dropTable(
                                            identifier.getDatabaseName(),
                                            identifier.getTableName(),
                                            !externalTable,
                                            false,
                                            true));

            // When drop a Hive external table, only the hive metadata is deleted and the data files
            // are not deleted.
            if (externalTable) {
                return;
            }

            // Deletes table directory to avoid schema in filesystem exists after dropping hive
            // table successfully to keep the table consistency between which in filesystem and
            // which in Hive metastore.
            Path path = getTableLocation(identifier);
            try {
                FileIO fileIO = fileIO(path);
                if (fileIO.exists(path)) {
                    fileIO.deleteDirectoryQuietly(path);
                }
                for (Path externalPath : externalPaths) {
                    if (fileIO.exists(externalPath)) {
                        fileIO.deleteDirectoryQuietly(externalPath);
                    }
                }
            } catch (Exception ee) {
                LOG.error("Delete directory[{}] fail for table {}", path, identifier, ee);
            }
        } catch (TException | TableNotExistException e) {
            throw new RuntimeException("Failed to drop table " + identifier.getFullName(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(
                    "Interrupted in call to dropTable " + identifier.getFullName(), e);
        }
    }

    @Override
    protected void createTableImpl(Identifier identifier, Schema schema) {
        try {
            boolean tableExists =
                    clients()
                            .run(
                                    (client ->
                                            client.tableExists(
                                                    identifier.getDatabaseName(),
                                                    identifier.getTableName())));
            if (tableExists) {
                throw new RuntimeException(
                        "Table "
                                + identifier.getFullName()
                                + " already exists, but this table is not a paimon table.");
            }
        } catch (TException | InterruptedException e) {
            throw new RuntimeException(e);
        }

        Pair<Path, Boolean> pair = initialTableLocation(schema.options(), identifier);
        Path location = pair.getLeft();
        boolean externalTable = pair.getRight();
        TableSchema tableSchema;
        try {
            tableSchema =
                    runWithLock(
                            identifier,
                            () ->
                                    schemaManager(identifier, location)
                                            .createTable(schema, externalTable));
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to create table " + identifier.getFullName(), e);
        }

        try {
            clients()
                    .execute(
                            client ->
                                    client.createTable(
                                            createHiveTable(
                                                    identifier,
                                                    tableSchema,
                                                    location,
                                                    externalTable)));
        } catch (AlreadyExistsException e) {
            // Another caller registered the same identifier while we were writing the schema. That
            // caller won the race and owns the metastore entry (and, for a managed winner, the
            // actual data files) - we must not touch it here, otherwise we would drop a table we do
            // not own. Only the schema files written by this call are cleaned up.
            cleanupFailedCreateSchema(identifier, location, externalTable);
            throw new RuntimeException(
                    "Table "
                            + identifier.getFullName()
                            + " was concurrently created by another caller.",
                    e);
        } catch (Exception e) {
            cleanupOnCreateTableFailure(identifier, location, externalTable);
            throw new RuntimeException("Failed to create table " + identifier.getFullName(), e);
        }
    }

    /**
     * Rolls back the table registration after {@code createHiveTable} failed, so no zombie entry is
     * left behind in the metastore. The metastore registration is the commit point of {@link
     * #createTableImpl(Identifier, Schema)}: the schema is written first, so removing the table
     * (and the schema files that have just been written for a managed table) restores the pre-call
     * state.
     *
     * <p>Cleanup only runs when this call can prove it owns the registered entry: the table stored
     * in the metastore must point at the {@code location} this call resolved. A concurrently
     * registered table (for example an external create that reused an existing filesystem schema at
     * a different location) is left untouched, so its data files are never deleted.
     */
    @VisibleForTesting
    void cleanupOnCreateTableFailure(Identifier identifier, Path location, boolean externalTable) {
        if (!ownsRegisteredTable(identifier, location)) {
            LOG.info(
                    "Skipping cleanup of [{}]: the registered table is not owned by this call.",
                    identifier.getFullName());
            return;
        }
        try {
            clients()
                    .execute(
                            client ->
                                    client.dropTable(
                                            identifier.getDatabaseName(),
                                            identifier.getTableName(),
                                            true,
                                            false));
        } catch (Exception e) {
            LOG.warn(
                    "Failed to clean up the metastore entry [{}] after a failed create table.",
                    identifier.getFullName(),
                    e);
        }
        if (!externalTable) {
            // For a managed table whose entry we owned, the schema files and the location were
            // created by this call, so they must be removed as well - otherwise a retry would
            // either
            // fail or silently reuse the stale schema.
            try {
                fileIO(location).deleteDirectoryQuietly(location);
            } catch (Exception e) {
                LOG.error(
                        "Delete directory[{}] fail for table {}",
                        location,
                        identifier.getFullName(),
                        e);
            }
        }
    }

    /**
     * Removes only the schema files written by this call when a competing caller won the
     * registration race. The metastore entry and any data files belong to the winner and are left
     * untouched.
     */
    private void cleanupFailedCreateSchema(
            Identifier identifier, Path location, boolean externalTable) {
        if (externalTable || ownsRegisteredTable(identifier, location)) {
            // An external table's files (and a table whose entry is ours) do not belong to the
            // winner in the external case, but for safety we only remove schema files for a managed
            // table whose registration we did not lose.
            return;
        }
        try {
            fileIO(location).deleteDirectoryQuietly(location);
        } catch (Exception e) {
            LOG.error(
                    "Delete directory[{}] fail for table {}",
                    location,
                    identifier.getFullName(),
                    e);
        }
    }

    /**
     * Returns whether the metastore entry registered for {@code identifier} points at the given
     * {@code location}, i.e. whether this call is the owner of the entry.
     */
    private boolean ownsRegisteredTable(Identifier identifier, Path location) {
        try {
            Table table =
                    clients()
                            .run(
                                    client ->
                                            client.getTable(
                                                    identifier.getDatabaseName(),
                                                    identifier.getTableName()));
            if (table == null) {
                return false;
            }
            return table.getSd().getLocation().equals(location.toString());
        } catch (Exception e) {
            LOG.warn(
                    "Could not determine ownership of the metastore entry [{}]; skipping cleanup.",
                    identifier.getFullName(),
                    e);
            return false;
        }
    }

    private Table createHiveTable(
            Identifier identifier, TableSchema tableSchema, Path location, boolean externalTable) {
        Map<String, String> options = tableSchema.options();
        checkArgument(Options.fromMap(options).get(TYPE) != FORMAT_TABLE);

        Map<String, String> tblProperties;
        if (syncAllProperties()) {
            tblProperties = new HashMap<>(options);
            // add primary-key, partition-key to tblproperties
            tblProperties.putAll(convertToPropertiesTableKey(tableSchema));
        } else {
            tblProperties = convertToPropertiesPrefixKey(options, HIVE_PREFIX);
            if (options.containsKey(PARTITION_EXPIRATION_TIME.key())) {
                // This property will be stored in the 'table_params' table of the HMS database for
                // querying by other engines or products.
                tblProperties.put(
                        PARTITION_EXPIRATION_TIME.key(),
                        options.get(PARTITION_EXPIRATION_TIME.key()));
            }
            if (options.containsKey(DATA_FILE_PATH_DIRECTORY.key())) {
                tblProperties.put(
                        DATA_FILE_PATH_DIRECTORY.key(),
                        options.get(DATA_FILE_PATH_DIRECTORY.key()));
            }
        }

        Table table = newHmsTable(identifier, tblProperties, null, externalTable);
        updateHmsTable(table, identifier, tableSchema, null, location);
        return table;
    }

    private Table createHiveFormatTable(
            Identifier identifier, TableSchema tableSchema, Path location, boolean externalTable) {
        CoreOptions coreOptions = new CoreOptions(tableSchema.options());
        checkArgument(coreOptions.type() == FORMAT_TABLE);

        // file.format option has a default value and cannot be empty.
        FormatTable.Format provider = FormatTable.parseFormat(coreOptions.formatType());

        Map<String, String> tblProperties = new HashMap<>(tableSchema.options());
        Table table = newHmsTable(identifier, tblProperties, provider, externalTable);
        updateHmsTable(table, identifier, tableSchema, provider, location);

        return table;
    }

    @Override
    protected void renameTableImpl(Identifier fromTable, Identifier toTable) {
        try {
            // Get fromTable's location before rename
            Path fromPath = getTableLocation(fromTable);
            Table table = renameHiveTable(fromTable, toTable);
            Path toPath = getTableLocation(toTable);
            FileIO fileIO = fileIO(fromPath);
            if (!isExternalTable(table)
                    && !fromPath.equals(toPath)
                    && !new FileSystemSchemaManager(fileIO, fromPath).listAllIds().isEmpty()) {
                // Rename the file system's table directory. Maintain consistency between tables in
                // the file system and tables in the Hive Metastore.
                try {
                    fileIO.rename(fromPath, toPath);
                } catch (IOException e) {
                    throw new RuntimeException(
                            "Failed to rename changes of table "
                                    + toTable.getFullName()
                                    + " to underlying files.",
                            e);
                }

                // update location
                locationHelper.specifyTableLocation(table, toPath.toString());
                clients()
                        .execute(
                                client ->
                                        client.alter_table(
                                                toTable.getDatabaseName(),
                                                toTable.getTableName(),
                                                table));
            }
        } catch (TException e) {
            throw new RuntimeException("Failed to rename table " + fromTable.getFullName(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in call to renameTable", e);
        }
    }

    private Table renameHiveTable(Identifier fromTable, Identifier toTable) {
        try {
            String fromDB = fromTable.getDatabaseName();
            String fromTableName = fromTable.getTableName();
            Table table = clients().run(client -> client.getTable(fromDB, fromTableName));
            table.setDbName(toTable.getDatabaseName());
            table.setTableName(toTable.getTableName());
            clients().execute(client -> client.alter_table(fromDB, fromTableName, table));

            return table;
        } catch (TException e) {
            throw new RuntimeException("Failed to rename table " + fromTable.getFullName(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted in call to renameTable", e);
        }
    }

    @Override
    protected void alterTableImpl(Identifier identifier, List<SchemaChange> changes)
            throws TableNotExistException, ColumnAlreadyExistException, ColumnNotExistException {
        Table table = getHmsTable(identifier);
        if (!isPaimonTable(table)) {
            throw new UnsupportedOperationException("Only data table support alter table.");
        }

        boolean isMainBranch = DEFAULT_MAIN_BRANCH.equals(identifier.getBranchNameOrDefault());
        FileSystemSchemaManager schemaManager =
                schemaManager(identifier, getTableLocation(identifier));
        TableSchema schema;
        try {
            // first commit changes to underlying files
            // Main-branch ALTERs need separate versions: a failed HMS update may delete this
            // call's version after a concurrent ALTER has already completed successfully.
            schema =
                    runWithLock(
                            identifier, () -> schemaManager.commitChanges(changes, !isMainBranch));
        } catch (TableNotExistException
                | ColumnAlreadyExistException
                | ColumnNotExistException
                | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to alter table " + identifier.getFullName(), e);
        }

        // currently only changes to main branch affects metastore
        if (!isMainBranch) {
            return;
        }

        Set<String> removedOptions =
                changes.stream()
                        .filter(c -> c instanceof SchemaChange.RemoveOption)
                        .map(c -> ((SchemaChange.RemoveOption) c).key())
                        .collect(Collectors.toSet());
        try {
            alterTableToHms(table, identifier, schema, removedOptions);
        } catch (Exception te) {
            schemaManager.deleteSchema(schema.id());
            throw new RuntimeException(te);
        }
    }

    private void alterTableToHms(
            Table table, Identifier identifier, TableSchema newSchema, Set<String> removedOptions)
            throws TException, InterruptedException {
        updateHmsTablePars(table, newSchema, removedOptions);
        Path location = getTableLocation(identifier, table);
        // file format is null, because only data table support alter table.
        updateHmsTable(table, identifier, newSchema, null, location);
        boolean skipUpdateStats = options.get(HIVE_SKIP_UPDATE_STATS);
        clients()
                .execute(
                        client ->
                                HiveAlterTableUtils.alterTable(
                                        client,
                                        identifier,
                                        table,
                                        skipUpdateStats,
                                        options.get(ALTER_TABLE_CASCADE)));
    }

    @Override
    protected void replaceTableImpl(
            Identifier identifier, FileStoreTable existingTable, Schema newSchema)
            throws TableNotExistException {
        Table hmsTable = getHmsTable(identifier);
        if (!isPaimonTable(hmsTable)) {
            throw new UnsupportedOperationException("Only data table support replaceTable.");
        }

        truncateTable(existingTable);

        SchemaManager schemaManager = existingTable.schemaManager();
        long newSchemaId;
        try {
            newSchemaId = runWithLock(identifier, () -> appendNewSchema(existingTable, newSchema));
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to replaceTable " + identifier.getFullName(), e);
        }

        // currently only changes to main branch affect metastore
        if (!DEFAULT_MAIN_BRANCH.equals(identifier.getBranchNameOrDefault())) {
            return;
        }

        try {
            TableSchema newTableSchema = schemaManager.schema(newSchemaId);
            alterTableToHms(hmsTable, identifier, newTableSchema, Collections.emptySet());
        } catch (Exception te) {
            schemaManager.deleteSchema(newSchemaId);
            throw new RuntimeException(te);
        }
    }

    @Override
    public boolean caseSensitive() {
        return options.getOptional(CASE_SENSITIVE).orElse(false);
    }

    @Override
    protected boolean allowCustomTablePath() {
        return true;
    }

    public boolean syncAllProperties() {
        return options.get(SYNC_ALL_PROPERTIES);
    }

    @Override
    public void repairCatalog() {
        List<String> databases;
        try {
            databases = listDatabasesInFileSystem(new Path(warehouse));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        for (String database : databases) {
            repairDatabase(database);
        }
    }

    @Override
    public void repairDatabase(String databaseName) {
        checkNotSystemDatabase(databaseName);

        // create database if needed
        try {
            getDatabase(databaseName);
        } catch (DatabaseNotExistException e) {
            createDatabaseImpl(databaseName, Collections.emptyMap());
        }

        // tables from file system
        List<String> tables;
        try {
            Database database = clients().run(client -> client.getDatabase(databaseName));
            tables = listTablesInFileSystem(new Path(locationHelper.getDatabaseLocation(database)));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        // repair tables
        for (String table : tables) {
            try {
                repairTable(Identifier.create(databaseName, table));
            } catch (TableNotExistException ignore) {
            }
        }
    }

    @Override
    public void repairTable(Identifier identifier) throws TableNotExistException {
        checkNotBranch(identifier, "repairTable");
        checkNotSystemTable(identifier, "repairTable");

        Path location = getTableLocation(identifier);
        TableSchema tableSchema =
                tableSchemaInFileSystem(location, identifier.getBranchNameOrDefault())
                        .orElseThrow(() -> new TableNotExistException(identifier));

        try {
            Table newTable = null;
            try {
                Table table = getHmsTable(identifier);
                newTable =
                        createHiveTable(identifier, tableSchema, location, isExternalTable(table));
                checkArgument(
                        isPaimonTable(table),
                        "Table %s is not a paimon table in hive metastore.",
                        identifier.getFullName());
                if (!newTable.getSd().getCols().equals(table.getSd().getCols())
                        || !newTable.getParameters().equals(table.getParameters())) {
                    alterTableToHms(table, identifier, tableSchema, Collections.emptySet());
                }
            } catch (TableNotExistException e) {
                // hive table does not exist.
                if (newTable == null) {
                    newTable =
                            createHiveTable(
                                    identifier,
                                    tableSchema,
                                    location,
                                    usingExternalTable(tableSchema.options()));
                }
                Table finalNewTable = newTable;
                clients().execute(client -> client.createTable(finalNewTable));
            }

            // repair partitions
            if (!tableSchema.partitionKeys().isEmpty() && !newTable.getPartitionKeys().isEmpty()) {
                // Do not close client, it is for HiveCatalog
                CoreOptions options = new CoreOptions(tableSchema.options());
                InternalRowPartitionComputer partitionComputer =
                        new InternalRowPartitionComputer(
                                options.partitionDefaultName(),
                                tableSchema.logicalPartitionType(),
                                tableSchema.partitionKeys().toArray(new String[0]),
                                options.legacyPartitionName());
                createPartitions(
                        identifier,
                        getTable(identifier).newReadBuilder().newScan().listPartitions().stream()
                                .map(partitionComputer::generatePartValues)
                                .collect(Collectors.toList()));
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void close() throws Exception {
        // do nothing
    }

    @Override
    public String warehouse() {
        return warehouse;
    }

    @Override
    public CatalogLoader catalogLoader() {
        return new HiveCatalogLoader(
                fileIO, new SerializableHiveConf(hiveConf), clientClassName, context, warehouse);
    }

    public Table getHmsTable(Identifier identifier)
            throws TableNotExistException, TableNoPermissionException {
        try {
            return clients()
                    .run(
                            client ->
                                    client.getTable(
                                            identifier.getDatabaseName(),
                                            identifier.getTableName()));
        } catch (NoSuchObjectException e) {
            throw new TableNotExistException(identifier);
        } catch (TException e) {
            if (e.getMessage() != null && e.getMessage().contains("Permission.NotAllow")) {
                throw new TableNoPermissionException(identifier, e);
            }
            throw new RuntimeException(
                    "Cannot determine if table " + identifier.getFullName() + " is a paimon table.",
                    e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(
                    "Interrupted in call to tableExists " + identifier.getFullName(), e);
        }
    }

    private static boolean isPaimonTable(Table table) {
        return INPUT_FORMAT_CLASS_NAME.equals(table.getSd().getInputFormat())
                && OUTPUT_FORMAT_CLASS_NAME.equals(table.getSd().getOutputFormat());
    }

    private boolean isFormatTable(Table table) {
        try {
            tryToFormatSchema(table);
            return true;
        } catch (UnsupportedOperationException e) {
            return false;
        }
    }

    public static boolean isView(Table table) {
        return table != null && TableType.VIRTUAL_VIEW.name().equals(table.getTableType());
    }

    private boolean isExternalTable(Table table) {
        return table != null && TableType.EXTERNAL_TABLE.name().equals(table.getTableType());
    }

    private static String currentUser() {
        String username = null;
        try {
            username = UserGroupInformation.getCurrentUser().getShortUserName();
        } catch (IOException e) {
            LOG.warn("Failed to get Hadoop user", e);
        }

        if (username != null) {
            return username;
        } else {
            LOG.warn("Hadoop user is null, defaulting to user.name");
            return System.getProperty("user.name");
        }
    }

    private Table newHmsTable(
            Identifier identifier,
            Map<String, String> tableParameters,
            @Nullable FormatTable.Format provider,
            boolean externalTable) {
        long currentTimeMillis = System.currentTimeMillis();
        Table table =
                new Table(
                        identifier.getTableName(),
                        identifier.getDatabaseName(),
                        currentUser(),
                        (int) (currentTimeMillis / 1000),
                        (int) (currentTimeMillis / 1000),
                        Integer.MAX_VALUE,
                        null,
                        Collections.emptyList(),
                        tableParameters,
                        null,
                        null,
                        externalTable
                                ? TableType.EXTERNAL_TABLE.name()
                                : TableType.MANAGED_TABLE.name());

        if (provider == null) {
            // normal paimon table
            table.getParameters().put(TABLE_TYPE_PROP, PAIMON_TABLE_IDENTIFIER);
            table.getParameters()
                    .put(hive_metastoreConstants.META_TABLE_STORAGE, STORAGE_HANDLER_CLASS_NAME);
        } else {
            // format table
            table.getParameters().put(TABLE_TYPE_PROP, provider.name());
            table.getParameters().put(FILE_FORMAT.key(), provider.name().toLowerCase(Locale.ROOT));
            table.getParameters().put(TYPE.key(), FORMAT_TABLE.toString());
        }

        if (externalTable) {
            table.getParameters().put(HIVE_EXTERNAL_TABLE_PROP, "TRUE");
        }
        return table;
    }

    private String getSerdeClassName(@Nullable FormatTable.Format provider) {
        if (provider == null) {
            return SERDE_CLASS_NAME;
        }
        switch (provider) {
            case CSV:
            case TEXT:
                return "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe";
            case PARQUET:
                return "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe";
            case ORC:
                return "org.apache.hadoop.hive.ql.io.orc.OrcSerde";
            case JSON:
                return "org.apache.hive.hcatalog.data.JsonSerDe";
        }
        return SERDE_CLASS_NAME;
    }

    private String getInputFormatName(@Nullable FormatTable.Format provider) {
        if (provider == null) {
            return INPUT_FORMAT_CLASS_NAME;
        }
        switch (provider) {
            case CSV:
            case TEXT:
            case JSON:
                return "org.apache.hadoop.mapred.TextInputFormat";
            case PARQUET:
                return "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat";
            case ORC:
                return "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat";
        }
        return INPUT_FORMAT_CLASS_NAME;
    }

    private String getOutputFormatClassName(@Nullable FormatTable.Format provider) {
        if (provider == null) {
            return OUTPUT_FORMAT_CLASS_NAME;
        }
        switch (provider) {
            case CSV:
            case TEXT:
            case JSON:
                return "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat";
            case PARQUET:
                return "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat";
            case ORC:
                return "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat";
        }
        return OUTPUT_FORMAT_CLASS_NAME;
    }

    private Map<String, String> setSerDeInfoParam(
            @Nullable FormatTable.Format provider, Map<String, String> tableParameters) {
        Map<String, String> param = new HashMap<>();
        if (provider == FormatTable.Format.CSV) {
            param.put(
                    FIELD_DELIM,
                    tableParameters.getOrDefault(
                            FIELD_DELIMITER.key(), options.get(FIELD_DELIMITER)));
        }
        return param;
    }

    private void updateHmsTable(
            Table table,
            Identifier identifier,
            TableSchema schema,
            @Nullable FormatTable.Format provider,
            Path location) {
        StorageDescriptor sd = table.getSd() != null ? table.getSd() : new StorageDescriptor();

        sd.setInputFormat(getInputFormatName(provider));
        sd.setOutputFormat(getOutputFormatClassName(provider));

        SerDeInfo serDeInfo = sd.getSerdeInfo() != null ? sd.getSerdeInfo() : new SerDeInfo();
        serDeInfo.setParameters(setSerDeInfoParam(provider, schema.options()));
        serDeInfo.setSerializationLib(getSerdeClassName(provider));
        sd.setSerdeInfo(serDeInfo);

        CoreOptions options = new CoreOptions(schema.options());
        boolean partitioned = !schema.partitionKeys().isEmpty();
        // Always treat partitioned format table as partitioned table in metastore
        if (provider == null && !options.partitionedTableInMetastore()) {
            partitioned = false;
        }
        if (partitioned) {
            Map<String, DataField> fieldMap =
                    schema.fields().stream()
                            .collect(Collectors.toMap(DataField::name, Function.identity()));
            List<FieldSchema> partitionFields = new ArrayList<>();
            for (String partitionKey : schema.partitionKeys()) {
                partitionFields.add(convertToFieldSchema(fieldMap.get(partitionKey)));
            }
            table.setPartitionKeys(partitionFields);

            Set<String> partitionKeys = new HashSet<>(schema.partitionKeys());
            List<FieldSchema> normalFields = new ArrayList<>();
            for (DataField field : schema.fields()) {
                if (!partitionKeys.contains(field.name())) {
                    normalFields.add(convertToColumnFieldSchema(field));
                }
            }
            sd.setCols(normalFields);
        } else {
            if (options.tagToPartitionField() != null) {
                // map a non-partitioned table to a partitioned table
                // partition field is tag field which is offered by user
                checkArgument(
                        schema.partitionKeys().isEmpty(),
                        "Partition table can not use timeTravelToPartitionField.");
                table.setPartitionKeys(
                        Collections.singletonList(
                                convertToFieldSchema(
                                        new DataField(
                                                0,
                                                options.tagToPartitionField(),
                                                DataTypes.STRING()))));
            }

            sd.setCols(
                    schema.fields().stream()
                            .map(this::convertToColumnFieldSchema)
                            .collect(Collectors.toList()));
        }
        table.setSd(sd);
        if (schema.comment() != null) {
            table.getParameters().put(COMMENT_PROP, schema.comment());
        }

        // update location
        if (location == null) {
            location = getTableLocation(identifier, table);
        }
        locationHelper.specifyTableLocation(table, location.toString());
    }

    private void updateHmsTablePars(Table table, TableSchema schema, Set<String> removedOptions) {
        if (syncAllProperties()) {
            table.getParameters().putAll(schema.options());
            table.getParameters().putAll(convertToPropertiesTableKey(schema));
        } else {
            table.getParameters()
                    .putAll(convertToPropertiesPrefixKey(schema.options(), HIVE_PREFIX));
        }
        removedOptions.forEach(table.getParameters()::remove);
    }

    private Map<String, String> convertToPropertiesTableKey(TableSchema tableSchema) {
        Map<String, String> properties = new HashMap<>();
        if (!tableSchema.primaryKeys().isEmpty()) {
            properties.put(
                    CoreOptions.PRIMARY_KEY.key(), String.join(",", tableSchema.primaryKeys()));
        }
        if (!tableSchema.partitionKeys().isEmpty()) {
            properties.put(
                    CoreOptions.PARTITION.key(), String.join(",", tableSchema.partitionKeys()));
        }
        if (!tableSchema.bucketKeys().isEmpty()) {
            properties.put(
                    CoreOptions.BUCKET_KEY.key(), String.join(",", tableSchema.bucketKeys()));
        }
        return properties;
    }

    @VisibleForTesting
    public IMetaStoreClient getHmsClient() {
        try {
            return clients().run(client -> client);
        } catch (Exception e) {
            throw new RuntimeException("Failed to close hms client:", e);
        }
    }

    /**
     * Converts a {@link DataField} to a Hive column, whose comment is stored in {@code
     * COLUMNS_V2.COMMENT} and thus has to be normalized. Use {@link #convertToFieldSchema} for
     * partition keys, which are stored in {@code PARTITION_KEYS.PKEY_COMMENT} instead.
     */
    private FieldSchema convertToColumnFieldSchema(DataField dataField) {
        return new FieldSchema(
                dataField.name(),
                HiveTypeUtils.toTypeInfo(dataField.type()).getTypeName(),
                HiveTableUtils.normalizeColumnComment(dataField.description()));
    }

    private FieldSchema convertToFieldSchema(DataField dataField) {
        return new FieldSchema(
                dataField.name(),
                HiveTypeUtils.toTypeInfo(dataField.type()).getTypeName(),
                dataField.description());
    }

    private FileSystemSchemaManager schemaManager(Identifier identifier, Path location) {
        return new FileSystemSchemaManager(
                fileIO(location), location, identifier.getBranchNameOrDefault());
    }

    public <T> T runWithLock(Identifier identifier, Callable<T> callable) throws Exception {
        try (Lock lock = createLock(identifier, null, null, new Options())) {
            return lock.runWithLock(callable);
        }
    }

    public static HiveConf createHiveConf(
            @Nullable String hiveConfDir,
            @Nullable String hadoopConfDir,
            Configuration defaultHadoopConf) {
        // try to load from system env.
        if (isNullOrWhitespaceOnly(hiveConfDir)) {
            hiveConfDir = possibleHiveConfPath();
        }

        // create HiveConf from hadoop configuration with hadoop conf directory configured.
        Configuration hadoopConf = defaultHadoopConf;
        if (!isNullOrWhitespaceOnly(hadoopConfDir)) {
            if (!addHadoopConfIfFound(hadoopConf, hadoopConfDir, new Options())) {
                String possiableUsedConfFiles =
                        "core-site.xml | hdfs-site.xml | yarn-site.xml | mapred-site.xml";
                throw new RuntimeException(
                        "Failed to load the hadoop conf from specified path:" + hadoopConfDir,
                        new FileNotFoundException(
                                "Please check the path none of the conf files ("
                                        + possiableUsedConfFiles
                                        + ") exist in the folder."));
            }
        }

        LOG.info("Setting hive conf dir as {}", hiveConfDir);
        if (hiveConfDir != null) {
            // ignore all the static conf file URLs that HiveConf may have set
            HiveConf.setHiveSiteLocation(null);
            HiveConf.setLoadMetastoreConfig(false);
            HiveConf.setLoadHiveServer2Config(false);
            HiveConf hiveConf = new HiveConf(hadoopConf, HiveConf.class);
            org.apache.hadoop.fs.Path hiveSite =
                    new org.apache.hadoop.fs.Path(hiveConfDir, HIVE_SITE_FILE);
            if (!hiveSite.toUri().isAbsolute()) {
                hiveSite = new org.apache.hadoop.fs.Path(new File(hiveSite.toString()).toURI());
            }
            try (InputStream inputStream = hiveSite.getFileSystem(hadoopConf).open(hiveSite)) {
                hiveConf.addResource(inputStream, hiveSite.toString());
                // trigger a read from the conf to avoid input stream is closed
                hiveConf.getVar(HiveConf.getConfVars("hive.metastore.uris"));
            } catch (IOException e) {
                throw new RuntimeException(
                        "Failed to load hive-site.xml from specified path:" + hiveSite, e);
            }
            hiveConf.addResource(hiveSite);

            return hiveConf;
        } else {
            HiveConf hiveConf = new HiveConf(hadoopConf, HiveConf.class);
            // user doesn't provide hive conf dir, we try to find it in classpath
            URL hiveSite =
                    Thread.currentThread().getContextClassLoader().getResource(HIVE_SITE_FILE);
            if (hiveSite != null) {
                LOG.info("Found {} in classpath: {}", HIVE_SITE_FILE, hiveSite);
                hiveConf.addResource(hiveSite);
            }
            return hiveConf;
        }
    }

    public static Catalog createHiveCatalog(CatalogContext context) {
        HiveConf hiveConf = createHiveConf(context);
        Options options = context.options();
        String warehouseStr = options.get(CatalogOptions.WAREHOUSE);
        if (warehouseStr == null) {
            warehouseStr = hiveConf.getVar(HiveConf.getConfVars("hive.metastore.warehouse.dir"));
        }
        Path warehouse = new Path(warehouseStr);
        Path uri =
                warehouse.toUri().getScheme() == null
                        ? new Path(FileSystem.getDefaultUri(hiveConf))
                        : warehouse;
        FileIO fileIO;
        try {
            fileIO = FileIO.get(uri, context);
            fileIO.checkOrMkdirs(warehouse);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }

        return new HiveCatalog(
                fileIO,
                hiveConf,
                options.get(HiveCatalogOptions.METASTORE_CLIENT_CLASS),
                context,
                warehouse.toString());
    }

    public static HiveConf createHiveConf(CatalogContext context) {
        String uri = context.options().get(CatalogOptions.URI);
        String hiveConfDir = context.options().get(HIVE_CONF_DIR);
        String hadoopConfDir = context.options().get(HADOOP_CONF_DIR);
        HiveConf hiveConf =
                HiveCatalog.createHiveConf(hiveConfDir, hadoopConfDir, context.hadoopConf());

        // always using user-set parameters overwrite hive-site.xml parameters
        context.options().toMap().forEach(hiveConf::set);
        if (uri != null) {
            hiveConf.set("hive.metastore.uris", uri);
        }

        if (hiveConf.get("hive.metastore.uris") == null) {
            LOG.error(
                    "Can't find hive metastore uri to connect: "
                            + " either set "
                            + CatalogOptions.URI.key()
                            + " for paimon "
                            + IDENTIFIER
                            + " catalog or set hive.metastore.uris in hive-site.xml or hadoop configurations."
                            + " Will use empty metastore uris, which means we may use a embedded metastore. The may cause unpredictable consensus problem.");
        }

        return hiveConf;
    }

    public static String possibleHiveConfPath() {
        return System.getenv("HIVE_CONF_DIR");
    }

    public int getBatchGetTableSize() {
        try {
            int size =
                    Integer.parseInt(
                            this.hiveConf.get(
                                    HiveConf.ConfVars.METASTORE_BATCH_RETRIEVE_MAX.varname,
                                    String.valueOf(
                                            HiveConf.ConfVars.METASTORE_BATCH_RETRIEVE_MAX
                                                    .getDefaultValue())));
            if (size < 1) {
                return DEFAULT_TABLE_BATCH_SIZE;
            } else {
                return size;
            }
        } catch (Exception e) {
            LOG.warn(
                    "parse batch size failed {}, use default batch size",
                    this.hiveConf.get(HiveConf.ConfVars.METASTORE_BATCH_RETRIEVE_MAX.varname),
                    e);
            return DEFAULT_TABLE_BATCH_SIZE;
        }
    }
}
