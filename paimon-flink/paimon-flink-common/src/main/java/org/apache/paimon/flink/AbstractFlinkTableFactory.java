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

package org.apache.paimon.flink;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.TableType;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.lakestream.LakeStreamTableFactory;
import org.apache.paimon.flink.sink.FlinkFormatTableSink;
import org.apache.paimon.flink.sink.FlinkTableSink;
import org.apache.paimon.flink.source.DataEvolutionDataTableSource;
import org.apache.paimon.flink.source.DataTableSource;
import org.apache.paimon.flink.source.SystemTableSource;
import org.apache.paimon.options.Options;
import org.apache.paimon.options.OptionsUtils;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.SensitiveConfigUtils;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.factories.DynamicTableFactory;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.types.logical.RowType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

import static java.lang.Boolean.parseBoolean;
import static org.apache.paimon.flink.FlinkConnectorOptions.FILESYSTEM_JOB_LEVEL_SETTINGS_ENABLED;
import static org.apache.paimon.flink.FlinkConnectorOptions.SCAN_BOUNDED;
import static org.apache.paimon.flink.FlinkConnectorOptions.SINK_CHANGELOG_AS_APPEND;
import static org.apache.paimon.flink.LogicalTypeConversion.toLogicalType;

/** Abstract paimon factory to create table source and table sink. */
public abstract class AbstractFlinkTableFactory
        implements DynamicTableSourceFactory, DynamicTableSinkFactory {

    private static final Logger LOG = LoggerFactory.getLogger(AbstractFlinkTableFactory.class);

    @Nullable private final FlinkCatalog flinkCatalog;

    /** Builds the source and sink of a lake-stream table; {@code null} when no store is named. */
    @Nullable private final LakeStreamTableFactory lakeStreamTableFactory;

    public AbstractFlinkTableFactory(@Nullable FlinkCatalog flinkCatalog) {
        this(flinkCatalog, null);
    }

    public AbstractFlinkTableFactory(
            @Nullable FlinkCatalog flinkCatalog,
            @Nullable LakeStreamTableFactory lakeStreamTableFactory) {
        this.flinkCatalog = flinkCatalog;
        this.lakeStreamTableFactory = lakeStreamTableFactory;
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        if (LakeStreamTableFactory.isLakeStreamRead(flinkCatalog, context)) {
            return createLakeStreamSource(context);
        }
        return createPaimonTableSource(context);
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        if (LakeStreamTableFactory.isLakeStreamWrite(flinkCatalog, context)) {
            Options options =
                    new Options(
                            context.getCatalogTable().getOptions(),
                            getDynamicConfigOptions(context));
            if (options.get(SINK_CHANGELOG_AS_APPEND)) {
                throw new ValidationException(
                        "sink.changelog-as-append is not supported for lake-stream writes.");
            }
            return createLakeStreamSink(context);
        }
        return createPaimonTableSink(context, buildPaimonTable(context));
    }

    /** The source that serves a lake-stream read, refused when no store is configured. */
    protected DynamicTableSource createLakeStreamSource(Context context) {
        if (lakeStreamTableFactory == null) {
            throw LakeStreamTableFactory.missingStoreError(context.getObjectIdentifier(), "read");
        }
        return lakeStreamTableFactory.createDynamicTableSource(context);
    }

    /** The sink that serves a lake-stream write, refused when no store is configured. */
    protected DynamicTableSink createLakeStreamSink(Context context) {
        if (lakeStreamTableFactory == null) {
            throw LakeStreamTableFactory.missingStoreError(
                    context.getObjectIdentifier(), "write to");
        }
        return lakeStreamTableFactory.createDynamicTableSink(context);
    }

    /** The source Paimon builds for a table that lake-stream mode does not claim. */
    protected DynamicTableSource createPaimonTableSource(Context context) {
        CatalogTable origin = context.getCatalogTable().getOrigin();
        Table table = getPaimonTable(origin, context);
        boolean unbounded =
                context.getConfiguration().get(ExecutionOptions.RUNTIME_MODE)
                        == RuntimeExecutionMode.STREAMING;
        Map<String, String> options = table.options();
        if (options.containsKey(SCAN_BOUNDED.key())
                && parseBoolean(options.get(SCAN_BOUNDED.key()))) {
            unbounded = false;
        }
        if (origin instanceof SystemCatalogTable) {
            return new SystemTableSource(table, unbounded, context.getObjectIdentifier());
        } else if (CoreOptions.fromMap(table.options()).dataEvolutionEnabled()) {
            return new DataEvolutionDataTableSource(
                    context.getObjectIdentifier(), table, unbounded, context);
        } else {
            return new DataTableSource(context.getObjectIdentifier(), table, unbounded, context);
        }
    }

    /** The sink Paimon builds for a table that lake-stream mode does not claim. */
    protected DynamicTableSink createPaimonTableSink(Context context, Table table) {
        if (table instanceof FormatTable) {
            return new FlinkFormatTableSink(
                    context.getObjectIdentifier(), (FormatTable) table, context);
        } else {
            return new FlinkTableSink(context.getObjectIdentifier(), table, context);
        }
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Collections.emptySet();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return new HashSet<>();
    }

    // ~ Tools ------------------------------------------------------------------

    static CatalogContext createCatalogContext(DynamicTableFactory.Context context) {
        return CatalogContext.create(
                Options.fromMap(context.getCatalogTable().getOptions()), new FlinkFileIOLoader());
    }

    Table getPaimonTable(CatalogTable origin, DynamicTableFactory.Context context) {
        if (origin instanceof SystemCatalogTable) {
            Map<String, String> dynamicOptions = getDynamicConfigOptions(context);
            return ((SystemCatalogTable) origin).table().copy(dynamicOptions);
        } else {
            return buildPaimonTable(context);
        }
    }

    Table buildPaimonTable(DynamicTableFactory.Context context) {
        CatalogTable origin = context.getCatalogTable().getOrigin();
        // matches Flink's schema (asserted below); also lets the preflight treat a
        // dynamic option that restates a normalized/default value as a no-op
        Schema schema = FlinkCatalog.fromCatalogTable(context.getCatalogTable());

        // FormatCatalogTable.getOptions() drops 'type'; restore the format table's
        // effective type so a no-op 'type'='format-table' isn't seen as a change
        Map<String, String> originOptions = origin.getOptions();
        if (origin instanceof FormatCatalogTable) {
            originOptions = new HashMap<>(originOptions);
            originOptions.putIfAbsent(CoreOptions.TYPE.key(), TableType.FORMAT_TABLE.toString());
        }
        Map<String, String> preflightOptions = originOptions;

        Map<String, String> dynamicOptions = getDynamicConfigOptions(context);
        dynamicOptions.forEach(
                (key, newValue) -> {
                    String oldValue = preflightOptions.get(key);
                    boolean unchanged =
                            Objects.equals(oldValue, newValue)
                                    || SchemaManager.isUnchangedNormalizedKey(
                                            key,
                                            oldValue,
                                            newValue,
                                            schema.primaryKeys(),
                                            schema.partitionKeys());
                    if (!unchanged) {
                        SchemaManager.checkAlterTableOption(
                                preflightOptions, key, oldValue, newValue);
                    }
                });
        Map<String, String> newOptions = new HashMap<>();
        newOptions.putAll(origin.getOptions());
        // dynamic options should override origin options
        newOptions.putAll(dynamicOptions);

        Table table;
        if (origin instanceof FormatCatalogTable) {
            FormatTable formatTable = ((FormatCatalogTable) origin).table();
            // The format sink validates this flag against the table options.
            String changelogAsAppend = dynamicOptions.get(SINK_CHANGELOG_AS_APPEND.key());
            table =
                    changelogAsAppend == null
                            ? formatTable
                            : formatTable.copy(
                                    Collections.singletonMap(
                                            SINK_CHANGELOG_AS_APPEND.key(), changelogAsAppend));
        } else {
            FileStoreTable fileStoreTable;
            if (origin instanceof DataCatalogTable) {
                fileStoreTable = (FileStoreTable) ((DataCatalogTable) origin).table();
            } else if (flinkCatalog == null) {
                // In case Paimon is directly used as a Flink connector, instead of through catalog.
                fileStoreTable = FileStoreTableFactory.create(createCatalogContext(context));
            } else {
                // In cases like materialized table, the Paimon table might not be DataCatalogTable,
                // but can still be acquired through the catalog.
                Identifier identifier =
                        Identifier.create(
                                context.getObjectIdentifier().getDatabaseName(),
                                context.getObjectIdentifier().getObjectName());
                try {
                    fileStoreTable = (FileStoreTable) flinkCatalog.catalog().getTable(identifier);
                } catch (Catalog.TableNotExistException e) {
                    throw new RuntimeException(e);
                }
            }
            table = fileStoreTable.copyWithoutTimeTravel(newOptions);
        }
        if (Options.fromMap(table.options()).get(FILESYSTEM_JOB_LEVEL_SETTINGS_ENABLED)) {
            Map<String, String> runtimeContext = getAllOptions(context);
            table.fileIO().setRuntimeContext(runtimeContext);
        }
        // notice that the Paimon table schema must be the same with the Flink's
        RowType rowType = toLogicalType(schema.rowType());
        List<String> partitionKeys = schema.partitionKeys();
        List<String> primaryKeys = schema.primaryKeys();

        // compare fields to ignore the outside nullability and nested fields' comments
        Preconditions.checkArgument(
                schemaEquals(toLogicalType(table.rowType()), rowType),
                "Flink schema and store schema are not the same, "
                        + "store schema is %s, Flink schema is %s",
                table.rowType(),
                rowType);

        Preconditions.checkArgument(
                table.partitionKeys().equals(partitionKeys),
                "Flink partitionKeys and store partitionKeys are not the same, "
                        + "store partitionKeys is %s, Flink partitionKeys is %s",
                table.partitionKeys(),
                partitionKeys);

        Preconditions.checkArgument(
                table.primaryKeys().equals(primaryKeys),
                "Flink primaryKeys and store primaryKeys are not the same, "
                        + "store primaryKeys is %s, Flink primaryKeys is %s",
                table.primaryKeys(),
                primaryKeys);

        return table;
    }

    @VisibleForTesting
    static boolean schemaEquals(RowType rowType1, RowType rowType2) {
        List<RowType.RowField> fieldList1 = rowType1.getFields();
        List<RowType.RowField> fieldList2 = rowType2.getFields();
        if (fieldList1.size() != fieldList2.size()) {
            return false;
        }
        for (int i = 0; i < fieldList1.size(); i++) {
            RowType.RowField f1 = fieldList1.get(i);
            RowType.RowField f2 = fieldList2.get(i);
            if (!f1.getName().equals(f2.getName()) || !f1.getType().equals(f2.getType())) {
                return false;
            }
        }
        return true;
    }

    /**
     * The dynamic option's format is:
     *
     * <p>Global Options: key = value .
     *
     * <p>Table Options: {@link
     * FlinkConnectorOptions#TABLE_DYNAMIC_OPTION_PREFIX}${catalog}.${database}.${tableName}.key =
     * value.
     *
     * <p>These job level options will be extracted and injected into the target table option. Table
     * options will override global options if there are conflicts.
     *
     * @param context The table factory context.
     * @return The dynamic options of this target table.
     */
    static Map<String, String> getDynamicConfigOptions(DynamicTableFactory.Context context) {
        Map<String, String> conf = getAllOptions(context);
        ObjectIdentifier identifier = context.getObjectIdentifier();
        String tableName =
                new Identifier(identifier.getDatabaseName(), identifier.getObjectName())
                        .getTableName();

        String template =
                String.format(
                        "^%s(?:%s|\\*)\\.(?:%s|\\*)\\.(?:%s|\\*)\\.(.+)",
                        Pattern.quote(FlinkConnectorOptions.TABLE_DYNAMIC_OPTION_PREFIX),
                        Pattern.quote(identifier.getCatalogName()),
                        Pattern.quote(identifier.getDatabaseName()),
                        Pattern.quote(tableName));
        Pattern pattern = Pattern.compile(template);
        Map<String, String> optionsFromTableConfig =
                OptionsUtils.convertToDynamicTableProperties(conf, "", pattern, 1);

        if (!optionsFromTableConfig.isEmpty()) {
            LOG.info(
                    "Loading dynamic table options for {} in table config: {}",
                    tableName,
                    SensitiveConfigUtils.redactMap(optionsFromTableConfig));
        }
        return optionsFromTableConfig;
    }

    public static Map<String, String> getAllOptions(DynamicTableFactory.Context context) {
        ReadableConfig config = context.getConfiguration();
        if (config instanceof Configuration) {
            return ((Configuration) config).toMap();
        } else if (config instanceof TableConfig) {
            return ((TableConfig) config).getConfiguration().toMap();
        } else {
            throw new IllegalArgumentException("Unexpected config: " + config.getClass());
        }
    }
}
