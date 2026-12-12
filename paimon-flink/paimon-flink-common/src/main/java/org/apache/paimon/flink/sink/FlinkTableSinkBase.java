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

package org.apache.paimon.flink.sink;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.ChangelogProducer;
import org.apache.paimon.CoreOptions.MergeEngine;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.flink.PaimonDataStreamSinkProvider;
import org.apache.paimon.flink.utils.ChangelogModeUtils;
import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.GeneratedColumn;
import org.apache.paimon.utils.GeneratedColumnRow;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.abilities.SupportsOverwrite;
import org.apache.flink.table.connector.sink.abilities.SupportsPartitioning;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DynamicTableFactory;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

import static org.apache.paimon.CoreOptions.CHANGELOG_PRODUCER;
import static org.apache.paimon.CoreOptions.CLUSTERING_COLUMNS;
import static org.apache.paimon.CoreOptions.CLUSTERING_INCREMENTAL;
import static org.apache.paimon.CoreOptions.CLUSTERING_INCREMENTAL_OPTIMIZE_WRITE;
import static org.apache.paimon.CoreOptions.CLUSTERING_STRATEGY;
import static org.apache.paimon.CoreOptions.MERGE_ENGINE;
import static org.apache.paimon.flink.FlinkConnectorOptions.CLUSTERING_SAMPLE_FACTOR;
import static org.apache.paimon.flink.FlinkConnectorOptions.CLUSTERING_SORT_IN_CLUSTER;
import static org.apache.paimon.flink.FlinkConnectorOptions.SINK_CHANGELOG_AS_APPEND;
import static org.apache.paimon.flink.FlinkConnectorOptions.SINK_CHANGELOG_KIND_FIELD;
import static org.apache.paimon.flink.FlinkConnectorOptions.SINK_CHANGELOG_TIME_FIELD;
import static org.apache.paimon.flink.FlinkConnectorOptions.SINK_KEY_ONLY_DELETES_ENABLED;
import static org.apache.paimon.flink.FlinkConnectorOptions.SINK_PARALLELISM;
import static org.apache.paimon.flink.LogicalTypeConversion.toLogicalType;
import static org.apache.paimon.flink.utils.ParallelismUtils.forwardParallelism;

/** Table sink to create sink. */
public abstract class FlinkTableSinkBase
        implements DynamicTableSink, SupportsOverwrite, SupportsPartitioning {

    protected final ObjectIdentifier tableIdentifier;
    protected final DynamicTableFactory.Context context;

    protected final Table table;

    private static final Logger LOG = LoggerFactory.getLogger(FlinkTableSinkBase.class);

    protected Map<String, String> staticPartitions = new HashMap<>();
    protected boolean overwrite = false;
    protected boolean rowLevelUpdate = false;

    public FlinkTableSinkBase(
            ObjectIdentifier tableIdentifier, Table table, DynamicTableFactory.Context context) {
        this.tableIdentifier = tableIdentifier;
        this.table = table;
        this.context = context;
    }

    @Override
    public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
        if (changelogAsAppend()) {
            validateChangelogAsAppend();
            // Event materialization needs before-images and full deletes, even if the source
            // advertises an upsert changelog. Do not enable the key-only deletes capability.
            return ChangelogMode.all();
        }
        if (table.primaryKeys().isEmpty()) {
            // Don't check this, for example, only inserts are available from the database, but the
            // plan phase contains all changelogs
            warnKeyOnlyDeletesIgnored("the table has no primary key");
            return requestedMode;
        } else {
            Options options = Options.fromMap(table.options());
            if (options.get(CHANGELOG_PRODUCER) == ChangelogProducer.INPUT) {
                warnKeyOnlyDeletesIgnored("'changelog-producer' is 'input'");
                return requestedMode;
            }

            if (options.get(MERGE_ENGINE) == MergeEngine.AGGREGATE) {
                warnKeyOnlyDeletesIgnored("'merge-engine' is 'aggregation'");
                return requestedMode;
            }

            if (options.get(MERGE_ENGINE) == MergeEngine.PARTIAL_UPDATE
                    && new CoreOptions(options).definedAggFunc()) {
                warnKeyOnlyDeletesIgnored(
                        "'merge-engine' is 'partial-update' with aggregation functions");
                return requestedMode;
            }

            // with primary key, default sink upsert
            ChangelogMode.Builder builder = ChangelogMode.newBuilder();
            for (RowKind kind : requestedMode.getContainedKinds()) {
                if (kind != RowKind.UPDATE_BEFORE) {
                    builder.addContainedKind(kind);
                }
            }
            if (options.get(FlinkConnectorOptions.SINK_KEY_ONLY_DELETES_ENABLED)) {
                ChangelogModeUtils.enableKeyOnlyDeletes(builder);
            }
            return builder.build();
        }
    }

    private void warnKeyOnlyDeletesIgnored(String reason) {
        if (Options.fromMap(table.options())
                .get(FlinkConnectorOptions.SINK_KEY_ONLY_DELETES_ENABLED)) {
            LOG.warn(
                    "'{}' is set to true for table {}, but it has no effect because {}.",
                    FlinkConnectorOptions.SINK_KEY_ONLY_DELETES_ENABLED.key(),
                    tableIdentifier.asSummaryString(),
                    reason);
        }
    }

    @Override
    public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
        Options conf = Options.fromMap(table.options());
        boolean materializeChangelog = conf.get(SINK_CHANGELOG_AS_APPEND);
        if (materializeChangelog) {
            validateChangelogAsAppend();
        }
        if (overwrite && !context.isBounded()) {
            throw new UnsupportedOperationException(
                    "Paimon doesn't support streaming INSERT OVERWRITE.");
        }
        String name = tableIdentifier.asSummaryString();
        int[] generatedColumns = columnsToGenerate(context, conf);

        if (table instanceof FormatTable) {
            FormatTable formatTable = (FormatTable) table;
            return new PaimonDataStreamSinkProvider(
                    (dataStream) ->
                            new FlinkFormatTableDataStreamSink(
                                            formatTable, overwrite, staticPartitions)
                                    .sinkFrom(dataStream),
                    name,
                    table);
        }

        int[] sparseUpdateColumns =
                conf.get(MERGE_ENGINE) == MergeEngine.SPARSE_UPDATE
                        ? sparseUpdateColumns(context)
                        : null;
        // Do not sink to log store when overwrite mode
        return new PaimonDataStreamSinkProvider(
                (dataStream) -> {
                    DataStream<RowData> input = dataStream;
                    if (materializeChangelog) {
                        RowType rowType = (RowType) toLogicalType(table.rowType());
                        SingleOutputStreamOperator<RowData> materialized =
                                input.map(
                                                new ChangelogAsAppend(
                                                        rowType,
                                                        conf.get(SINK_CHANGELOG_KIND_FIELD),
                                                        conf.get(SINK_CHANGELOG_TIME_FIELD)))
                                        .returns(InternalTypeInfo.of(rowType))
                                        .name("Materialize changelog as append");
                        forwardParallelism(materialized, input);
                        input = materialized;
                    }
                    if (generatedColumns.length > 0) {
                        SingleOutputStreamOperator<RowData> generated =
                                input.map(
                                                new GeneratedColumnMapFunction(
                                                        table.rowType(), generatedColumns),
                                                input.getType())
                                        .name("Paimon generated columns");
                        if (materializeChangelog) {
                            forwardParallelism(generated, input);
                        }
                        input = generated;
                    }
                    FlinkSinkBuilder builder =
                            createSinkBuilder().withSparseUpdateColumns(sparseUpdateColumns);
                    builder.forRowData(
                            new DataStream<>(
                                    input.getExecutionEnvironment(), input.getTransformation()));
                    if (!conf.get(CLUSTERING_INCREMENTAL)
                            || conf.get(CLUSTERING_INCREMENTAL_OPTIMIZE_WRITE)) {
                        builder.clusteringIfPossible(
                                conf.get(CLUSTERING_COLUMNS),
                                conf.get(CLUSTERING_STRATEGY),
                                conf.get(CLUSTERING_SORT_IN_CLUSTER),
                                conf.get(CLUSTERING_SAMPLE_FACTOR));
                    }
                    if (overwrite) {
                        builder.overwrite(staticPartitions);
                    }
                    conf.getOptional(SINK_PARALLELISM).ifPresent(builder::parallelism);
                    return builder.build();
                },
                name,
                table);
    }

    @Nullable
    private int[] sparseUpdateColumns(Context context) {
        int[][] targets = context.getTargetColumns().orElse(null);
        if (targets == null) {
            return null;
        }
        List<String> catalogColumns =
                this.context.getCatalogTable().getResolvedSchema().getColumnNames();
        Set<String> supplied = new HashSet<>(staticPartitions.keySet());
        for (int[] target : targets) {
            supplied.add(catalogColumns.get(target[0]));
        }
        // Flink pads and reorders the runtime row to the physical table schema. Keep that
        // layout for routing and project the supplied columns when the writer consumes it.
        List<String> physicalColumns = table.rowType().getFieldNames();
        int[] projection =
                IntStream.range(0, physicalColumns.size())
                        .filter(i -> supplied.contains(physicalColumns.get(i)))
                        .toArray();
        return projection.length == physicalColumns.size() ? null : projection;
    }

    private int[] columnsToGenerate(Context context, Options conf) {
        org.apache.paimon.types.RowType rowType = table.rowType();
        if (rowLevelUpdate || !GeneratedColumnRow.hasGeneratedColumns(rowType)) {
            return new int[0];
        }
        int[][] targets = null;
        try {
            targets = context.getTargetColumns().orElse(null);
        } catch (NoSuchMethodError ignored) {
            // Flink 1.16 and 1.17 do not expose target columns and write full rows.
        }
        boolean fullRow = targets == null || targets.length == 0;
        boolean materializeChangelog = conf.get(SINK_CHANGELOG_AS_APPEND);
        if (fullRow && !materializeChangelog) {
            return new int[0];
        }

        Set<String> supplied = new HashSet<>(staticPartitions.keySet());
        if (fullRow) {
            supplied.addAll(rowType.getFieldNames());
        } else {
            List<String> columnNames =
                    this.context.getCatalogTable().getResolvedSchema().getColumnNames();
            for (int[] path : targets) {
                // Target paths include virtual columns, while the runtime row contains physical
                // ones.
                supplied.add(columnNames.get(path[0]));
            }
        }
        if (materializeChangelog) {
            String kind = conf.get(SINK_CHANGELOG_KIND_FIELD);
            String time = conf.get(SINK_CHANGELOG_TIME_FIELD);
            // Materialization supplies these fields before generated expressions run.
            supplied.add(kind);
            supplied.add(time);
            for (DataField field : rowType.getFields()) {
                if (dependsOnChangelogMetadata(rowType, field, kind, time)) {
                    supplied.remove(field.name());
                }
            }
        }
        List<DataField> fields = rowType.getFields();
        int[] generated =
                IntStream.range(0, fields.size())
                        .filter(i -> fields.get(i).generationExpression() != null)
                        .filter(i -> !supplied.contains(fields.get(i).name()))
                        .toArray();
        for (int index : generated) {
            String name = fields.get(index).name();
            if (table.primaryKeys().contains(name)
                    || (!table.primaryKeys().isEmpty() && table.partitionKeys().contains(name))) {
                throw new UnsupportedOperationException(
                        "Flink SQL does not support omitting generated column '"
                                + name
                                + "' used as a primary key or partition column in a primary-key table. "
                                + "Supply its value explicitly.");
            }
        }
        return generated;
    }

    private boolean changelogAsAppend() {
        return Options.fromMap(table.options()).get(SINK_CHANGELOG_AS_APPEND);
    }

    /**
     * Row-level deletes remove stored events. Data Evolution tables can apply them through deletion
     * vectors or partition truncation without reaching changelog negotiation, so reject them when
     * the delete is planned.
     */
    protected void rejectRowLevelDeleteForChangelogAsAppend() {
        if (changelogAsAppend()) {
            throw new ValidationException(
                    "sink.changelog-as-append does not support row-level DELETE.");
        }
    }

    private void validateChangelogAsAppend() {
        Options options = Options.fromMap(table.options());
        if (!(table instanceof FileStoreTable) || !table.primaryKeys().isEmpty()) {
            throw new ValidationException(
                    "sink.changelog-as-append requires a non-keyed file-store table.");
        }
        if (overwrite) {
            throw new ValidationException(
                    "sink.changelog-as-append does not support INSERT OVERWRITE.");
        }
        for (ConfigOption<Boolean> option :
                Arrays.asList(
                        CoreOptions.IGNORE_DELETE,
                        CoreOptions.IGNORE_UPDATE_BEFORE,
                        SINK_KEY_ONLY_DELETES_ENABLED)) {
            if (options.get(option)) {
                throw new ValidationException(
                        "sink.changelog-as-append does not support " + option.key() + "=true.");
            }
        }
        if (table.options().containsKey(CoreOptions.ROWKIND_FIELD.key())) {
            throw new ValidationException(
                    "sink.changelog-as-append does not support rowkind.field.");
        }
        String kind = options.get(SINK_CHANGELOG_KIND_FIELD);
        String time = options.get(SINK_CHANGELOG_TIME_FIELD);
        if (table.partitionKeys().contains(kind) || table.partitionKeys().contains(time)) {
            throw new ValidationException("Changelog metadata cannot be partition fields.");
        }
        org.apache.paimon.types.RowType rowType = table.rowType();
        new ChangelogAsAppend(toLogicalType(rowType), kind, time);
        for (DataField field : rowType.getFields()) {
            if (staticPartitions.containsKey(field.name())
                    && dependsOnChangelogMetadata(rowType, field, kind, time)) {
                throw new ValidationException(
                        "sink.changelog-as-append cannot assign a static partition to '"
                                + field.name()
                                + "' because it depends on changelog metadata.");
            }
            if (field.defaultValue() != null
                    && !field.name().equals(kind)
                    && !field.name().equals(time)) {
                throw new ValidationException(
                        "sink.changelog-as-append requires payload columns without defaults: "
                                + field.name());
            }
        }
    }

    private static boolean dependsOnChangelogMetadata(
            org.apache.paimon.types.RowType rowType, DataField field, String kind, String time) {
        if (field.generationExpression() == null
                || field.name().equals(kind)
                || field.name().equals(time)) {
            return false;
        }
        List<String> sources = GeneratedColumn.create(rowType, field).sourceNames();
        return sources.contains(kind) || sources.contains(time);
    }

    protected FlinkSinkBuilder createSinkBuilder() {
        return new FlinkSinkBuilder(table);
    }

    @Override
    public DynamicTableSink copy() {
        FlinkTableSink copied = new FlinkTableSink(tableIdentifier, table, context);
        copied.staticPartitions = new HashMap<>(staticPartitions);
        copied.overwrite = overwrite;
        copied.rowLevelUpdate = rowLevelUpdate;
        return copied;
    }

    @Override
    public String asSummaryString() {
        return "PaimonSink";
    }

    @Override
    public void applyStaticPartition(Map<String, String> partition) {
        table.partitionKeys()
                .forEach(
                        partitionKey -> {
                            if (partition.containsKey(partitionKey)) {
                                this.staticPartitions.put(
                                        partitionKey, partition.get(partitionKey));
                            }
                        });
    }

    @Override
    public void applyOverwrite(boolean overwrite) {
        this.overwrite = overwrite;
    }
}
