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

package org.apache.paimon.table;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.KeyValueFileStore;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.mergetree.compact.LookupMergeFunction;
import org.apache.paimon.mergetree.compact.MergeFunctionFactory;
import org.apache.paimon.mergetree.compact.SparseUpdateMergeFunction;
import org.apache.paimon.operation.AbstractFileStoreWrite;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.operation.KeyValueFileStoreScan;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.schema.KeyValueFieldsExtractor;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.query.LocalTableQuery;
import org.apache.paimon.table.sink.SparseUpdateTableWrite;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.DataTableScan;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.KeyValueTableRead;
import org.apache.paimon.table.source.MergeTreeSplitGenerator;
import org.apache.paimon.table.source.PrimaryKeyBatchScan;
import org.apache.paimon.table.source.SplitGenerator;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ChainTableUtils;
import org.apache.paimon.utils.RowKindFilter;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.ChangelogProducer.FULL_COMPACTION;
import static org.apache.paimon.predicate.PredicateBuilder.and;
import static org.apache.paimon.predicate.PredicateBuilder.pickTransformFieldMapping;
import static org.apache.paimon.predicate.PredicateBuilder.splitAnd;

/** {@link FileStoreTable} for primary key table. */
public class PrimaryKeyFileStoreTable extends AbstractFileStoreTable {

    private static final long serialVersionUID = 1L;

    // Options before applying dynamic overrides. Never reuse across schemas or branches.
    @Nullable private transient volatile Map<String, String> persistedOptions;

    @VisibleForTesting
    PrimaryKeyFileStoreTable(FileIO fileIO, Path path, TableSchema tableSchema) {
        this(fileIO, path, tableSchema, CatalogEnvironment.empty());
    }

    public PrimaryKeyFileStoreTable(
            FileIO fileIO,
            Path path,
            TableSchema tableSchema,
            CatalogEnvironment catalogEnvironment) {
        super(fileIO, path, tableSchema, catalogEnvironment);
        // The factory has already read the requested branch's schema. The branch option
        // itself may only be applied by the subsequent copy.
        this.persistedOptions = tableSchema.options();
    }

    @Override
    public KeyValueFileStore store() {
        return (KeyValueFileStore) runtimeStore();
    }

    @Override
    protected KeyValueFileStore createStore(TableSchema runtimeSchema) {
        RowType rowType = runtimeSchema.logicalRowType();
        CoreOptions options = coreOptions();
        boolean sparseUpdate = options.mergeEngine() == CoreOptions.MergeEngine.SPARSE_UPDATE;
        KeyValueFieldsExtractor extractor =
                sparseUpdate
                        ? SparseUpdateMergeFunction.fieldsExtractor()
                        : PrimaryKeyTableUtils.PrimaryKeyFieldsExtractor.EXTRACTOR;

        RowType keyType = new RowType(extractor.keyFields(runtimeSchema));
        List<String> deleteNotNullFields = deleteNotNullFields(options);
        RowType valueType =
                deleteNotNullFields == null
                        ? rowType
                        : rowType.copy(
                                rowType.getFields().stream()
                                        .map(
                                                field ->
                                                        deleteNotNullFields.contains(field.name())
                                                                ? field
                                                                : field.copy(true))
                                        .collect(Collectors.toList()));
        if (sparseUpdate) {
            valueType = SparseUpdateMergeFunction.storageType(valueType);
        }

        MergeFunctionFactory<KeyValue> mfFactory =
                PrimaryKeyTableUtils.createMergeFunctionFactory(runtimeSchema);
        if (options.needLookup()
                && (!sparseUpdate || options.changelogProducer() != FULL_COMPACTION)) {
            mfFactory = LookupMergeFunction.wrap(mfFactory, options, keyType, valueType);
        }

        return new KeyValueFileStore(
                fileIO(),
                schemaManager(),
                runtimeSchema,
                runtimeSchema.crossPartitionUpdate(),
                options,
                runtimeSchema.logicalPartitionType(),
                keyType,
                valueType,
                extractor,
                mfFactory,
                identifier(),
                catalogEnvironment);
    }

    @Override
    public FileStoreTable copy(TableSchema schema) {
        FileStoreTable copy = super.copy(schema);
        if (copy instanceof PrimaryKeyFileStoreTable) {
            PrimaryKeyFileStoreTable primary = (PrimaryKeyFileStoreTable) copy;
            primary.persistedOptions =
                    schema.id() == tableSchema.id()
                                    && currentBranch().equals(primary.currentBranch())
                            ? persistedOptions
                            : null;
        }
        return copy;
    }

    @Override
    protected TableSchema copySchemaWithOptions(
            TableSchema target,
            Map<String, String> options,
            Set<String> overrides,
            Map<String, String> dynamicOptions) {
        // Only a single call with the complete set of persisted options can be a copy.
        boolean mayBeCopy =
                dynamicOptions.containsKey(CoreOptions.MERGE_ENGINE.key())
                        && dynamicOptions.keySet().stream()
                                .anyMatch(PrimaryKeyFileStoreTable::isNestedDependency);
        if ((target == tableSchema && !mayBeCopy)
                || CoreOptions.fromMap(options).mergeEngine()
                        != CoreOptions.MergeEngine.AGGREGATE) {
            return target.copy(options);
        }
        if (mayBeCopy && persistedOptions == null) {
            persistedOptions = schemaManager().schema(tableSchema.id()).options();
        }
        TableSchema latest = null;
        RowType current = tableSchema.logicalRowType();
        for (DataField field : target.fields()) {
            RowType to = arrayRow(field.type());
            if (to == null) {
                continue;
            }
            String prefix = CoreOptions.FIELDS_PREFIX + "." + field.name() + ".";
            for (String suffix :
                    Arrays.asList(CoreOptions.NESTED_KEY, CoreOptions.NESTED_SEQUENCE_FIELD)) {
                String key = prefix + suffix;
                String value = options.get(key);
                if (value == null) {
                    continue;
                }
                RowType source = current;
                if (overrides.contains(key)) {
                    if (!mayBeCopy || !dynamicOptions.containsKey(key)) {
                        continue;
                    }
                    // Copying this table's effective options preserves explicit overrides,
                    // even if the same name occurs in a different schema.
                    if (isDynamicOption(key)
                            && names(value).equals(names(tableSchema.options().get(key)))) {
                        continue;
                    }
                    if (!isCopiedDependency(dynamicOptions, persistedOptions, key)) {
                        // The latest options can also be applied to a historical snapshot.
                        if (target == tableSchema) {
                            continue;
                        }
                        if (latest == null) {
                            latest = schemaManager().latest().orElse(tableSchema);
                        }
                        if (!isCopiedDependency(dynamicOptions, latest.options(), key)) {
                            continue;
                        }
                        source = latest.logicalRowType();
                    }
                    overrides.remove(key);
                }
                if (!source.containsField(field.id())) {
                    continue;
                }
                DataField original = source.getField(field.id());
                RowType from = arrayRow(original.type());
                if (from != null && original.name().equals(field.name()) && !from.equals(to)) {
                    options.put(key, mapNestedNames(from, to, value, target.options().get(key)));
                }
            }
        }
        return target.copy(options);
    }

    private static boolean isCopiedDependency(
            Map<String, String> supplied, Map<String, String> persisted, String key) {
        return names(supplied.get(key)).equals(names(persisted.get(key)))
                && persisted.keySet().stream()
                        .allMatch(
                                option ->
                                        supplied.containsKey(option)
                                                || option.equals(CoreOptions.PATH.key())
                                                || option.equals(CoreOptions.BRANCH.key()));
    }

    private static boolean isNestedDependency(String key) {
        return key.startsWith(CoreOptions.FIELDS_PREFIX + ".")
                && (key.endsWith("." + CoreOptions.NESTED_KEY)
                        || key.endsWith("." + CoreOptions.NESTED_SEQUENCE_FIELD));
    }

    @Nullable
    private static RowType arrayRow(DataType type) {
        if (type instanceof ArrayType) {
            DataType element = ((ArrayType) type).getElementType();
            if (element instanceof RowType) {
                return (RowType) element;
            }
        }
        return null;
    }

    private static List<String> names(@Nullable String value) {
        return value == null
                ? Collections.emptyList()
                : Arrays.stream(value.split(",")).map(String::trim).collect(Collectors.toList());
    }

    private static String mapNestedNames(
            RowType source, RowType target, String value, @Nullable String previous) {
        List<String> configured = names(value);
        List<String> original = names(previous);
        if (configured.equals(original)) {
            return value;
        }
        List<String> mapped = new ArrayList<>();
        for (String name : configured) {
            if (!source.containsField(name) || !target.containsField(source.getField(name).id())) {
                return previous == null ? value : previous;
            }
            mapped.add(target.getField(source.getField(name).id()).name());
        }
        // A different column can take over an old key's name. Never mix parts of two groups.
        for (String name : original) {
            if (configured.contains(name) && !mapped.contains(name)) {
                return previous;
            }
        }
        return String.join(",", mapped);
    }

    @Override
    protected SplitGenerator splitGenerator() {
        KeyValueFileStore store = store();
        return new MergeTreeSplitGenerator(
                store.newKeyComparator(),
                store.options(),
                schema().logicalTrimmedPrimaryKeysType());
    }

    @Override
    public boolean supportStreamingReadOverwrite() {
        return new CoreOptions(tableSchema.options()).streamingReadOverwrite();
    }

    @Override
    protected BiConsumer<FileStoreScan, Predicate> nonPartitionFilterConsumer() {
        return (scan, predicate) -> {
            // currently we can only perform filter push down on keys
            // consider this case:
            //   data file 1: insert key = a, value = 1
            //   data file 2: update key = a, value = 2
            //   filter: value = 1
            // if we perform filter push down on values, data file 1 will be chosen, but data
            // file 2 will be ignored, and the final result will be key = a, value = 1 while the
            // correct result is an empty set
            List<Predicate> keyFilters =
                    pickTransformFieldMapping(
                            splitAnd(predicate),
                            tableSchema.fieldNames(),
                            tableSchema.trimmedPrimaryKeys());
            if (!keyFilters.isEmpty()) {
                ((KeyValueFileStoreScan) scan).withKeyFilter(and(keyFilters));
            }

            // support value filter in bucket level
            ((KeyValueFileStoreScan) scan).withValueFilter(predicate);
        };
    }

    @Override
    public InnerTableRead newRead() {
        CoreOptions options = coreOptions();
        KeyValueTableRead read =
                new KeyValueTableRead(
                        () -> store().newRead(),
                        () -> store().newBatchRawFileRead(),
                        schema(),
                        options,
                        catalogEnvironment.dependencyReadContext());
        return options.mergeEngine() == CoreOptions.MergeEngine.SPARSE_UPDATE
                ? read.withReadType(rowType())
                : read;
    }

    @Override
    public DataTableScan newScan() {
        return newScan(FileStoreTable::newSnapshotReader);
    }

    @Override
    public DataTableScan newScan(SnapshotReaderFactory snapshotReaderFactory) {
        return new PrimaryKeyBatchScan(
                this,
                snapshotReaderFactory.create(this),
                catalogEnvironment.tableQueryAuth(coreOptions()),
                null);
    }

    @Override
    public TableWriteImpl<KeyValue> newWrite(String commitUser) {
        return newWrite(commitUser, null);
    }

    @Override
    public TableWriteImpl<KeyValue> newWrite(String commitUser, @Nullable Integer writeId) {
        return newWrite(store().newWrite(commitUser, writeId));
    }

    @Override
    public TableWriteImpl<KeyValue> newPostponeFixedBucketWrite(
            String commitUser, @Nullable Integer writeId) {
        return newWrite(store().newPostponeFixedBucketWrite(commitUser));
    }

    private TableWriteImpl<KeyValue> newWrite(AbstractFileStoreWrite<KeyValue> storeWrite) {
        CoreOptions options = coreOptions();
        if (options.mergeEngine() == CoreOptions.MergeEngine.SPARSE_UPDATE) {
            return new SparseUpdateTableWrite(
                    schema(), options, storeWrite, this::createRowKeyExtractor, rowKindGenerator());
        }
        KeyValue kv = new KeyValue();
        List<String> deleteNotNullFields = deleteNotNullFields(options);
        return new TableWriteImpl<>(
                rowType(),
                storeWrite,
                this::createRowKeyExtractor,
                (record, rowKind) ->
                        kv.replace(
                                record.primaryKey(),
                                KeyValue.UNKNOWN_SEQUENCE,
                                rowKind,
                                record.row()),
                rowKindGenerator(),
                RowKindFilter.of(options),
                deleteNotNullFields);
    }

    @Nullable
    private List<String> deleteNotNullFields(CoreOptions options) {
        if (options.mergeEngine() != CoreOptions.MergeEngine.DEDUPLICATE
                || schema().crossPartitionUpdate()) {
            return null;
        }

        List<String> fields = new ArrayList<>(schema().primaryKeys());
        fields.addAll(options.sequenceField());
        return fields;
    }

    @Override
    public LocalTableQuery newLocalTableQuery() {
        return new LocalTableQuery(this);
    }

    @Override
    @Nullable
    protected Runnable newExpireRunnable() {
        if (coreOptions().bucket() == BucketMode.POSTPONE_BUCKET) {
            return null;
        }

        Runnable expire = super.newExpireRunnable();
        CoreOptions options = coreOptions();
        if (expire == null || !ChainTableUtils.isScanFallbackDeltaBranch(options)) {
            return expire;
        }

        FileStoreTable snapshotTable = switchToBranch(options.scanFallbackSnapshotBranch());
        // Use the Snapshot branch's own retention and changelog lifecycle settings, not the
        // Delta writer's runtime overrides.
        ExpireSnapshots snapshotBranchExpire =
                snapshotTable
                        .newExpireSnapshots()
                        .config(snapshotTable.coreOptions().expireConfig());
        return () -> {
            expire.run();
            snapshotBranchExpire.expire();
        };
    }
}
