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

package org.apache.paimon.spark.globalindex;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.CentroidIndexFile;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.CentroidVectorGlobalIndexer;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexFileReadWrite;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.VectorIndexUtils;
import org.apache.paimon.globalindex.VectorTrainingModel;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexerFactory;
import org.apache.paimon.globalindex.bitmap.CentroidScalarIndex;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.io.DataInputDeserializer;
import org.apache.paimon.io.DataOutputSerializer;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.TextMatch;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.ProjectedRow;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.apache.paimon.shade.guava30.com.google.common.collect.Iterators;
import org.apache.paimon.shade.guava30.com.google.common.collect.PeekingIterator;

import org.apache.spark.HashPartitioner;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.SparkSession;

import javax.annotation.Nullable;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import scala.Tuple2;

import static org.apache.paimon.spark.globalindex.CentroidGlobalIndexTopoBuilder.closeOnTaskCompletion;
import static org.apache.paimon.spark.globalindex.CentroidIndexFields.commitMessage;
import static org.apache.paimon.spark.globalindex.CentroidIndexFields.scanGroups;
import static org.apache.paimon.spark.globalindex.CentroidIndexFields.withExtraFields;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Adds scalar indexes using an existing Bitmap or the persisted vector routing model. */
public final class CentroidIndexFieldAppender {

    private CentroidIndexFieldAppender() {}

    public static List<CommitMessage> build(
            SparkSession spark,
            FileStoreTable table,
            String indexType,
            DataField vectorField,
            List<DataField> requestedFields,
            @Nullable PartitionPredicate partitionFilter)
            throws IOException {
        return build(
                spark,
                table,
                indexType,
                vectorField,
                CentroidIndexFields.bitmapFields(requestedFields),
                partitionFilter);
    }

    public static List<CommitMessage> build(
            SparkSession spark,
            FileStoreTable table,
            String indexType,
            DataField vectorField,
            Map<DataField, String> requestedFields,
            @Nullable PartitionPredicate partitionFilter)
            throws IOException {
        checkArgument(
                table.coreOptions().dataEvolutionEnabled(),
                "Centroid scalar fields require a Data Evolution table.");
        checkArgument(!requestedFields.isEmpty(), "Specify at least one extra field.");
        CentroidGlobalIndexTopoBuilder.validateScalarFields(requestedFields);
        Map<Integer, String> requestedTypes =
                CentroidIndexFields.extraFieldIndexTypes(requestedFields);

        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        Collection<List<IndexManifestEntry>> groups =
                scanGroups(table, snapshot, indexType, vectorField, partitionFilter);

        List<CommitMessage> messages = new ArrayList<>();
        List<FieldRange> ranges = new ArrayList<>();
        int fieldFileCount = 0;
        Set<DataField> projectedFields = new LinkedHashSet<>();
        Map<Long, RowType> buildSchemas = new HashMap<>();
        RowType rowType = table.rowType();
        buildSchemas.put(table.schema().id(), rowType);
        Map<Integer, DataField> requestedById =
                requestedFields.keySet().stream()
                        .collect(Collectors.toMap(DataField::id, Function.identity()));
        long snapshotId = snapshot.id();
        long schemaId = table.schema().id();
        byte[] sourceMeta = new DataEvolutionIndexSourceMeta(snapshotId, schemaId).serialize();
        IndexPathFactory paths = table.store().pathFactory().globalIndexFileFactory();
        for (List<IndexManifestEntry> group : groups) {
            GlobalIndexMeta meta = group.get(0).indexFile().globalIndexMeta();
            int[] oldFieldIds = meta.extraFieldIds();
            Map<Integer, String> oldTypes = CentroidIndexFields.extraFieldIndexTypes(group);
            CentroidIndexFields.checkExistingTypes(oldFieldIds, oldTypes, requestedFields);
            List<DataField> addedFields =
                    requestedFields.keySet().stream()
                            .filter(
                                    field ->
                                            Arrays.stream(oldFieldIds)
                                                    .noneMatch(id -> id == field.id()))
                            .collect(Collectors.toList());
            if (addedFields.isEmpty()) {
                for (IndexManifestEntry entry : group) {
                    IndexFileMeta file = entry.indexFile();
                    if (!CentroidIndexMeta.isScalarIndex(file)) {
                        continue;
                    }
                    CentroidIndexFile descriptor =
                            (CentroidIndexFile) CentroidIndexMeta.file(file, paths);
                    DataField field = requestedById.get(descriptor.fieldId());
                    if (field != null) {
                        checkFieldType(table, buildSchemas, file, field);
                    }
                }
                continue;
            }
            checkArgument(
                    table.coreOptions().globalIndexColumnUpdateAction()
                            != CoreOptions.GlobalIndexColumnUpdateAction.IGNORE,
                    "Centroid scalar fields require THROW_ERROR or DROP_PARTITION_INDEX.");
            Map<Integer, String> extraFieldIndexTypes = new HashMap<>(oldTypes);
            extraFieldIndexTypes.putAll(requestedTypes);
            List<DataField> fields = new ArrayList<>();
            fields.add(vectorField);
            for (int id : oldFieldIds) {
                checkArgument(
                        rowType.containsField(id),
                        "Existing scalar field ID %s is missing. Rebuild the centroid index.",
                        id);
                fields.add(rowType.getField(id));
            }
            fields.addAll(addedFields);
            int[] extraFieldIds = fields.stream().skip(1).mapToInt(DataField::id).toArray();
            List<IndexFileMeta> replaced = new ArrayList<>(group.size());
            List<IndexFileMeta> retained = new ArrayList<>(group.size());
            Map<Long, ScalarBatch> batches = new HashMap<>();
            CentroidIndexFile router = null;
            for (IndexManifestEntry entry : group) {
                IndexFileMeta file = entry.indexFile();
                GlobalIndexMeta current = file.globalIndexMeta();
                checkState(
                        Arrays.equals(oldFieldIds, current.extraFieldIds()),
                        "Mixed centroid scalar fields.");
                replaced.add(file);
                CentroidIndexFile descriptor =
                        (CentroidIndexFile) CentroidIndexMeta.file(file, paths);
                if (descriptor.routingModel()) {
                    checkState(router == null, "Duplicate centroid router.");
                    router = descriptor;
                } else {
                    ScalarBatch batch =
                            batches.computeIfAbsent(
                                    descriptor.rowIdOffset(), ignored -> new ScalarBatch());
                    if (descriptor.scalarIndex()) {
                        int fieldId = descriptor.fieldId();
                        checkState(
                                Arrays.stream(oldFieldIds).anyMatch(id -> id == fieldId)
                                        && batch.indexes.put(fieldId, descriptor) == null,
                                "Unexpected centroid scalar index file for field %s.",
                                fieldId);
                        long buildSchemaId =
                                checkFieldType(
                                        table, buildSchemas, file, rowType.getField(fieldId));
                        checkState(
                                batch.schemaId == -1 || batch.schemaId == buildSchemaId,
                                "Mixed centroid scalar index schemas.");
                        batch.schemaId = buildSchemaId;
                    } else {
                        batch.vectorCount = Math.addExact(batch.vectorCount, file.rowCount());
                    }
                }
                retained.add(
                        withExtraFields(
                                file,
                                extraFieldIds,
                                sourceMeta,
                                group.size() == 1 ? extraFieldIndexTypes : Collections.emptyMap()));
            }
            IndexManifestEntry first = group.get(0);
            checkState(router != null, "Missing centroid routing model.");
            for (ScalarBatch batch : batches.values()) {
                checkState(
                        batch.vectorCount > 0
                                && router.nlist() > 0
                                && batch.indexes.size() == oldFieldIds.length,
                        "Centroid scalar index files do not cover the range's fields.");
                for (CentroidIndexFile index : batch.indexes.values()) {
                    checkState(
                            index.rowCount() == batch.vectorCount,
                            "Centroid scalar index row count differs from the batch vector count.");
                }
                CentroidIndexFile bitmap =
                        Arrays.stream(oldFieldIds)
                                .mapToObj(batch.indexes::get)
                                .filter(
                                        index ->
                                                BitmapGlobalIndexerFactory.IDENTIFIER.equals(
                                                        index.scalarIndexType()))
                                .findFirst()
                                .orElse(null);
                CentroidIndexFile batchIndex =
                        bitmap == null ? batch.indexes.get(oldFieldIds[0]) : bitmap;
                ranges.add(
                        new FieldRange(
                                first,
                                batchIndex,
                                router,
                                bitmap == null ? null : rowType.getField(bitmap.fieldId()),
                                fields,
                                extraFieldIndexTypes,
                                oldFieldIds.length,
                                fieldFileCount));
                fieldFileCount += addedFields.size();
                projectedFields.addAll(addedFields);
            }
            messages.add(
                    commitMessage(
                            first.partition(), first.bucket(), retained, replaced, snapshotId));
        }

        if (!ranges.isEmpty()) {
            List<ManifestEntry> dataFiles =
                    table.store()
                            .newScan()
                            .withSnapshot(snapshot)
                            .withPartitionFilter(partitionFilter)
                            .plan()
                            .files();
            List<Range> indexedRanges =
                    ranges.stream()
                            .map(range -> range.range)
                            .distinct()
                            .collect(Collectors.toList());
            Options options = new Options(table.options());
            List<IndexedSplit> splits =
                    GlobalIndexBuilderUtils.createShardIndexedSplits(
                            table,
                            dataFiles,
                            DefaultGlobalIndexTopoBuilder.rowsPerShard(options),
                            indexedRanges);
            messages.addAll(
                    writeFields(
                            spark,
                            table,
                            options,
                            snapshotId,
                            sourceMeta,
                            ranges,
                            fieldFileCount,
                            splits,
                            new RowType(new ArrayList<>(projectedFields))));
        }
        return messages;
    }

    private static final class ScalarBatch {
        final Map<Integer, CentroidIndexFile> indexes = new HashMap<>();
        long vectorCount;
        long schemaId = -1;
    }

    private static long checkFieldType(
            FileStoreTable table,
            Map<Long, RowType> buildSchemas,
            IndexFileMeta file,
            DataField field) {
        long schemaId = DataEvolutionIndexSourceMeta.fromIndexFile(file).sourceSchemaId();
        checkState(schemaId >= 0, "Missing centroid scalar index build schema.");
        RowType buildType =
                buildSchemas.computeIfAbsent(
                        schemaId, id -> table.schemaManager().schema(id).logicalRowType());
        checkArgument(
                buildType.containsField(field.id())
                        && field.type().equalsIgnoreNullable(buildType.getField(field.id()).type()),
                "Scalar field '%s' has changed type. Rebuild the centroid index.",
                field.name());
        return schemaId;
    }

    private static List<CommitMessage> writeFields(
            SparkSession spark,
            FileStoreTable table,
            Options options,
            long snapshotId,
            byte[] sourceMeta,
            List<FieldRange> ranges,
            int fieldFileCount,
            List<IndexedSplit> splits,
            RowType keyType)
            throws IOException {
        checkState(!splits.isEmpty(), "No source rows for centroid scalar fields.");
        JavaSparkContext sc = new JavaSparkContext(spark.sparkContext());
        int writeTasks = DefaultGlobalIndexTopoBuilder.parallelism(fieldFileCount, options);
        int readTasks = DefaultGlobalIndexTopoBuilder.parallelism(splits.size(), options);
        // A Bitmap supplies positions for a whole batch. Otherwise route each overlapping split.
        List<Tuple2<Integer, byte[]>> positionTasks = new ArrayList<>();
        NavigableMap<Long, Integer> routed = new TreeMap<>();
        for (int i = 0; i < ranges.size(); i++) {
            FieldRange range = ranges.get(i);
            if (range.bitmapField == null) {
                routed.put(range.range.to, i);
            } else {
                positionTasks.add(new Tuple2<>(i, null));
            }
        }
        List<byte[]> splitBytes = new ArrayList<>(splits.size());
        for (IndexedSplit split : splits) {
            splitBytes.add(InstantiationUtil.serializeObject(split));
            // One source split can span several adjacent batches with different local row IDs.
            Range source = split.rowRanges().get(0);
            for (int id : routed.tailMap(source.from, true).values()) {
                Range batch = ranges.get(id).range;
                if (batch.from > source.to) {
                    break;
                }
                IndexedSplit part =
                        new IndexedSplit(
                                split.dataSplit(),
                                Collections.singletonList(Range.intersection(source, batch)),
                                null);
                positionTasks.add(new Tuple2<>(id, InstantiationUtil.serializeObject(part)));
            }
        }
        int[] outputRanges = new int[fieldFileCount];
        int[] rangeOutputOffsets = new int[ranges.size() + 1];
        int[] outputFieldPositions = new int[fieldFileCount];
        for (int i = 0; i < ranges.size(); i++) {
            FieldRange range = ranges.get(i);
            int outputId = range.firstOutputId;
            rangeOutputOffsets[i] = outputId;
            for (DataField field : range.addedFields()) {
                outputRanges[outputId] = i;
                outputFieldPositions[outputId] = keyType.getFieldIndex(field.name());
                outputId++;
            }
        }
        rangeOutputOffsets[ranges.size()] = fieldFileCount;
        Broadcast<Tuple2<byte[], int[]>> rangePlans = sc.broadcast(serializeRanges(ranges));
        try {
            checkState(!positionTasks.isEmpty(), "No vector positions for centroid scalar fields.");
            JavaPairRDD<Long, Tuple2<Integer, Long>> membership =
                    sc.parallelizePairs(
                                    positionTasks,
                                    DefaultGlobalIndexTopoBuilder.parallelism(
                                            positionTasks.size(), options))
                            .flatMapToPair(
                                    task -> {
                                        int id = task._1();
                                        FieldRange range = rangePlan(rangePlans.value(), id);
                                        return range.rows(table, id, task._2());
                                    });
            JavaPairRDD<Long, byte[]> values =
                    sc.parallelize(splitBytes, readTasks)
                            .mapPartitionsToPair(ids -> new ScalarRows(table, keyType, ids));

            // Read the new fields once and repartition their values by output index file.
            JavaPairRDD<Integer, Tuple2<Long, byte[]>> rowsByFieldFile =
                    values.join(membership, Math.max(writeTasks, readTasks))
                            .mapPartitionsToPair(
                                    rows ->
                                            fieldValues(
                                                    keyType,
                                                    rangeOutputOffsets,
                                                    outputFieldPositions,
                                                    rows));
            List<byte[]> outputs =
                    rowsByFieldFile
                            .repartitionAndSortWithinPartitions(new HashPartitioner(writeTasks))
                            .mapPartitions(
                                    rows -> {
                                        Tuple2<byte[], int[]> plans = rangePlans.value();
                                        GlobalIndexFileReadWrite files = indexFiles(table);
                                        PeekingIterator<Tuple2<Integer, Tuple2<Long, byte[]>>>
                                                input = Iterators.peekingIterator(rows);
                                        List<byte[]> finished = new ArrayList<>();
                                        while (input.hasNext()) {
                                            int id = input.peek()._1();
                                            finished.add(
                                                    rangePlan(plans, outputRanges[id])
                                                            .write(
                                                                    table,
                                                                    files,
                                                                    id,
                                                                    input,
                                                                    snapshotId,
                                                                    sourceMeta));
                                        }
                                        return finished.iterator();
                                    })
                            .collect();
            checkState(
                    outputs.size() == fieldFileCount,
                    "Missing source rows for a centroid scalar index.");
            return CommitMessageSerializer.deserializeAll(outputs);
        } finally {
            rangePlans.destroy();
        }
    }

    private static Iterator<Tuple2<Integer, Tuple2<Long, byte[]>>> fieldValues(
            RowType keyType,
            int[] rangeOutputOffsets,
            int[] outputFieldPositions,
            Iterator<Tuple2<Long, Tuple2<byte[], Tuple2<Integer, Long>>>> rows) {
        InternalRowSerializer rowSerializer = new InternalRowSerializer(keyType);
        DataInputDeserializer input = new DataInputDeserializer();
        InternalRow.FieldGetter[] getters = new InternalRow.FieldGetter[keyType.getFieldCount()];
        KeySerializer[] serializers = new KeySerializer[keyType.getFieldCount()];
        for (int i = 0; i < getters.length; i++) {
            getters[i] = InternalRow.createFieldGetter(keyType.getTypeAt(i), i);
            serializers[i] = KeySerializer.create(keyType.getTypeAt(i));
        }
        return Iterators.concat(
                Iterators.transform(
                        rows,
                        row -> {
                            Tuple2<Integer, Long> position = row._2()._2();
                            int rangeId = position._1();
                            int from = rangeOutputOffsets[rangeId];
                            int to = rangeOutputOffsets[rangeId + 1];
                            List<Tuple2<Integer, Tuple2<Long, byte[]>>> values =
                                    new ArrayList<>(to - from);
                            input.setBuffer(row._2()._1());
                            InternalRow keys;
                            try {
                                keys = rowSerializer.deserialize(input);
                            } catch (IOException e) {
                                throw new UncheckedIOException(e);
                            }
                            for (int outputId = from; outputId < to; outputId++) {
                                int column = outputFieldPositions[outputId];
                                Object value = getters[column].getFieldOrNull(keys);
                                byte[] bytes =
                                        value == null ? null : serializers[column].serialize(value);
                                values.add(
                                        new Tuple2<>(outputId, new Tuple2<>(position._2(), bytes)));
                            }
                            return values.iterator();
                        }));
    }

    private static GlobalIndexFileReadWrite indexFiles(FileStoreTable table) {
        return new GlobalIndexFileReadWrite(
                table.fileIO(), table.store().pathFactory().globalIndexFileFactory());
    }

    private static Tuple2<byte[], int[]> serializeRanges(List<FieldRange> ranges)
            throws IOException {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        int[] offsets = new int[ranges.size() + 1];
        for (int i = 0; i < ranges.size(); i++) {
            payload.write(InstantiationUtil.serializeObject(ranges.get(i)));
            offsets[i + 1] = payload.size();
        }
        return new Tuple2<>(payload.toByteArray(), offsets);
    }

    private static FieldRange rangePlan(Tuple2<byte[], int[]> plans, int id) {
        int[] offsets = plans._2();
        try {
            return InstantiationUtil.deserializeObject(
                    new ByteArrayInputStream(
                            plans._1(), offsets[id], offsets[id + 1] - offsets[id]),
                    CentroidIndexFieldAppender.class.getClassLoader());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(
                    "Cannot deserialize centroid scalar index range plan.", e);
        }
    }

    private static <T> T deserialize(byte[] bytes) throws IOException, ClassNotFoundException {
        return InstantiationUtil.deserializeObject(
                bytes, CentroidIndexFieldAppender.class.getClassLoader());
    }

    private static final class FieldRange implements Serializable {

        private static final long serialVersionUID = 1L;

        private final BinaryRow partition;
        private final int bucket;
        private final Range range;
        private final Range indexRange;
        private final String indexType;
        private final int nlist;
        private final Path path;
        private final long fileSize;
        private final long rowCount;
        private final byte[] metadata;
        @Nullable private final DataField bitmapField;
        private final List<DataField> fields;
        private final Map<Integer, String> extraFieldIndexTypes;
        private final int oldFieldCount;
        private final int firstOutputId;

        private FieldRange(
                IndexManifestEntry entry,
                CentroidIndexFile descriptor,
                CentroidIndexFile router,
                @Nullable DataField bitmapField,
                List<DataField> fields,
                Map<Integer, String> extraFieldIndexTypes,
                int oldFieldCount,
                int firstOutputId) {
            this.partition = entry.partition();
            this.bucket = entry.bucket();
            this.indexRange = entry.indexFile().globalIndexMeta().rowRange();
            long firstRowId = indexRange.from + descriptor.rowIdOffset();
            this.range = new Range(firstRowId, firstRowId + descriptor.rowRangeSize() - 1);
            this.indexType = entry.indexFile().indexType();
            this.nlist = router.nlist();
            CentroidIndexFile source = bitmapField == null ? router : descriptor;
            this.path = source.filePath();
            this.fileSize = source.fileSize();
            this.rowCount = descriptor.rowCount();
            this.metadata = source.metadata();
            this.bitmapField = bitmapField;
            this.fields = fields;
            this.extraFieldIndexTypes = extraFieldIndexTypes;
            this.oldFieldCount = oldFieldCount;
            this.firstOutputId = firstOutputId;
        }

        private List<DataField> addedFields() {
            return fields.subList(oldFieldCount + 1, fields.size());
        }

        private Iterator<Tuple2<Long, Tuple2<Integer, Long>>> rows(
                FileStoreTable table, int id, @Nullable byte[] split) throws Exception {
            RoaringNavigableMap64 rows;
            if (bitmapField != null) {
                GlobalIndexIOMeta bitmap =
                        new GlobalIndexIOMeta(path, fileSize, rowCount, metadata);
                rows = CentroidScalarIndex.rowIds(indexFiles(table), bitmap, bitmapField);
            } else {
                rows = route(table, deserialize(split));
            }
            long rangeSize = range.count();
            return Iterators.transform(
                    rows.iterator(),
                    encoded -> {
                        checkState(
                                encoded >= 0 && encoded / rangeSize < nlist,
                                "Invalid centroid position: %s.",
                                encoded);
                        long rowId = range.from + encoded % rangeSize;
                        return new Tuple2<>(rowId, new Tuple2<>(id, encoded));
                    });
        }

        // A Full Text file omits null strings, so it cannot enumerate every indexed vector.
        private RoaringNavigableMap64 route(FileStoreTable table, IndexedSplit split)
                throws Exception {
            DataField vector = fields.get(0);
            Options options = new Options(table.options());
            options.setString(indexType + ".sharding", "centroid");
            CentroidVectorGlobalIndexer indexer =
                    CentroidGlobalIndexTopoBuilder.createIndexer(indexType, vector, options);
            CentroidIndexFile router =
                    new CentroidIndexFile(path, fileSize, 0, metadata, true, false, nlist, 0, 0);
            byte[] payload = indexer.readRoutingModel(indexFiles(table), router);
            TableRead read =
                    table.newReadBuilder()
                            .withReadType(RowType.of(vector, SpecialFields.ROW_ID))
                            .newRead();
            InternalRow.FieldGetter getter = InternalRow.createFieldGetter(vector.type(), 0);
            RoaringNavigableMap64 rows = new RoaringNavigableMap64();
            Range part = split.rowRanges().get(0);
            try (VectorTrainingModel model = indexer.restoreTrainingModel(payload);
                    CloseableIterator<InternalRow> input =
                            read.createReader(split).toCloseableIterator()) {
                checkState(model.nlist() == nlist, "Routing nlist differs from manifest metadata.");
                while (input.hasNext()) {
                    InternalRow row = input.next();
                    long rowId = row.getLong(1);
                    if (rowId < part.from || rowId > part.to || row.isNullAt(0)) {
                        continue;
                    }
                    float[] value = VectorIndexUtils.toFloatArray(getter.getFieldOrNull(row));
                    rows.add(
                            CentroidScalarIndex.encodeRowId(
                                    model.assignCentroid(value),
                                    range.count(),
                                    rowId - range.from));
                }
            }
            return rows;
        }

        private byte[] write(
                FileStoreTable table,
                GlobalIndexFileReadWrite files,
                int id,
                PeekingIterator<Tuple2<Integer, Tuple2<Long, byte[]>>> rows,
                long snapshotId,
                byte[] sourceMeta)
                throws Exception {
            DataField field = addedFields().get(id - firstOutputId);
            List<ResultEntry> entries =
                    CentroidGlobalIndexTopoBuilder.writeScalarIndex(
                            new Options(table.options()),
                            files,
                            rows,
                            id,
                            field,
                            TextMatch.INDEX_TYPE.equals(extraFieldIndexTypes.get(field.id())),
                            range.from - indexRange.from,
                            range.count(),
                            Function.identity());
            checkState(
                    entries.size() == 1 && entries.get(0).rowCount() == rowCount,
                    "Source rows do not cover the centroid scalar index for field '%s'.",
                    field.name());
            List<IndexFileMeta> added =
                    GlobalIndexBuilderUtils.toIndexFileMetas(
                            table.fileIO(),
                            table.coreOptions(),
                            indexRange,
                            fields,
                            indexType,
                            entries,
                            sourceMeta);
            return new CommitMessageSerializer()
                    .serialize(
                            commitMessage(
                                    partition, bucket, added, Collections.emptyList(), snapshotId));
        }
    }

    private static final class ScalarRows implements Iterator<Tuple2<Long, byte[]>>, AutoCloseable {

        private final Iterator<byte[]> splits;
        private final TableRead read;
        private final int rowIdPosition;
        private final ProjectedRow keys;
        private final InternalRowSerializer serializer;
        private final DataOutputSerializer output = new DataOutputSerializer(128);

        private CloseableIterator<InternalRow> rows = CloseableIterator.empty();

        private ScalarRows(FileStoreTable table, RowType keyType, Iterator<byte[]> splits) {
            this.splits = splits;
            this.read =
                    table.newReadBuilder()
                            .withReadType(SpecialFields.rowTypeWithRowId(keyType))
                            .newRead();
            this.rowIdPosition = keyType.getFieldCount();
            this.keys = ProjectedRow.from(IntStream.range(0, rowIdPosition).toArray());
            this.serializer = new InternalRowSerializer(keyType);
            closeOnTaskCompletion(this);
        }

        @Override
        public boolean hasNext() {
            try {
                while (!rows.hasNext()) {
                    close();
                    if (!splits.hasNext()) {
                        return false;
                    }
                    IndexedSplit split = deserialize(splits.next());
                    rows = read.createReader(split).toCloseableIterator();
                }
                return true;
            } catch (Exception e) {
                throw new RuntimeException("Cannot read centroid scalar source rows.", e);
            }
        }

        @Override
        public Tuple2<Long, byte[]> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            InternalRow row = rows.next();
            try {
                output.clear();
                serializer.serialize(keys.replaceRow(row), output);
                return new Tuple2<>(row.getLong(rowIdPosition), output.getCopyOfBuffer());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public void close() throws Exception {
            CloseableIterator<InternalRow> current = rows;
            rows = CloseableIterator.empty();
            current.close();
        }
    }
}
