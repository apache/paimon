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

package org.apache.paimon.io;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.KeyValueSerializerTest;
import org.apache.paimon.TestKeyValueGenerator;
import org.apache.paimon.append.AppendOnlyWriter;
import org.apache.paimon.append.BucketedAppendCompactManager;
import org.apache.paimon.compression.CompressOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fileindex.FileIndexOptions;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FileFormatDiscover;
import org.apache.paimon.format.FlushingFileFormat;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.format.SimpleColStats;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileIOFinder;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.memory.HeapMemorySegmentPool;
import org.apache.paimon.operation.BlobFileContext;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.stats.StatsTestUtils;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.CommitIncrement;
import org.apache.paimon.utils.FailingFileIO;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.StatsCollectorFactories;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.apache.paimon.TestKeyValueGenerator.DEFAULT_ROW_TYPE;
import static org.apache.paimon.TestKeyValueGenerator.KEY_TYPE;
import static org.apache.paimon.TestKeyValueGenerator.createTestSchemaManager;
import static org.apache.paimon.io.DataFileTestUtils.newFile;
import static org.apache.paimon.stats.StatsTestUtils.convertWithoutSchemaEvolution;
import static org.apache.paimon.utils.FileStorePathFactoryTest.createNonPartFactory;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for reading and writing {@link KeyValue} data files. */
public class KeyValueFileReadWriteTest {

    private final DataFileTestDataGenerator gen =
            DataFileTestDataGenerator.builder().memTableCapacity(20).build();

    @TempDir java.nio.file.Path tempDir;

    @Test
    public void testReadNonExistentFile() {
        KeyValueFileReaderFactory readerFactory =
                createReaderFactory(tempDir.toString(), "avro", null, null);
        assertThatThrownBy(
                        () ->
                                readerFactory.createRecordReader(
                                        newFile("non_avro_file.avro", 0, 0, 1, 0)))
                .hasMessageContaining(
                        "you can configure 'snapshot.time-retained' option with a larger value.");
    }

    @Test
    public void testConcurrentCreateRecordReaderBuildsFormatMappingOnce() throws Exception {
        AtomicInteger readerFactoryCreations = new AtomicInteger();
        CountDownLatch firstCreationStarted = new CountDownLatch(1);
        CountDownLatch releaseCreation = new CountDownLatch(1);
        FileFormat blockingFormat =
                new FlushingFileFormat("avro") {
                    @Override
                    public FormatReaderFactory createReaderFactory(
                            RowType dataSchemaRowType,
                            RowType projectedRowType,
                            List<Predicate> filters) {
                        readerFactoryCreations.incrementAndGet();
                        firstCreationStarted.countDown();
                        try {
                            releaseCreation.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                        return super.createReaderFactory(
                                dataSchemaRowType, projectedRowType, filters);
                    }
                };
        KeyValueFileReaderFactory readerFactory =
                createReaderFactory(tempDir.toString(), ignored -> blockingFormat, null, null);
        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            Future<RecordReader<KeyValue>> first =
                    executor.submit(
                            () ->
                                    readerFactory.createRecordReader(
                                            newFile("concurrent-1.avro", 0, 0, 1, 0)));
            assertThat(firstCreationStarted.await(10, TimeUnit.SECONDS)).isTrue();
            Future<RecordReader<KeyValue>> second =
                    executor.submit(
                            () ->
                                    readerFactory.createRecordReader(
                                            newFile("concurrent-2.avro", 0, 0, 1, 0)));

            Thread.sleep(500);
            assertThat(readerFactoryCreations.get()).isEqualTo(1);

            releaseCreation.countDown();
            assertThatThrownBy(() -> first.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(java.io.FileNotFoundException.class);
            assertThatThrownBy(() -> second.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(java.io.FileNotFoundException.class);
        } finally {
            releaseCreation.countDown();
            executor.shutdownNow();
        }
    }

    @RepeatedTest(10)
    public void testWriteAndReadDataFileWithStatsCollectingRollingFile() throws Exception {
        testWriteAndReadDataFileImpl("avro");
    }

    @RepeatedTest(10)
    public void testWriteAndReadDataFileWithFileExtractingRollingFile() throws Exception {
        testWriteAndReadDataFileImpl("avro-extract");
    }

    @Test
    public void testMergeTreeCompactionIgnoresRowLimit() throws Exception {
        Options options = new Options();
        options.set(CoreOptions.TARGET_FILE_ROW_NUM, 2L);
        KeyValueFileWriterFactory writerFactory =
                createWriterFactory(tempDir.toString(), "avro", options);
        List<KeyValue> content = gen.next().content;

        RollingFileWriter<KeyValue, DataFileMeta> appendWriter =
                writerFactory.createRollingMergeTreeFileWriter(0, FileSource.APPEND);
        appendWriter.write(CloseableIterator.fromList(content, kv -> {}));
        appendWriter.close();

        RollingFileWriter<KeyValue, DataFileMeta> compactWriter =
                writerFactory.createRollingMergeTreeFileWriter(0, FileSource.COMPACT);
        compactWriter.write(CloseableIterator.fromList(content, kv -> {}));
        compactWriter.close();

        // Writes roll by rows (cap=2); compaction output is size-only, so it is not row-split.
        assertThat(appendWriter.result().size()).isGreaterThan(1);
        assertThat(compactWriter.result()).hasSize(1);
    }

    private void testWriteAndReadDataFileImpl(String format) throws Exception {
        DataFileTestDataGenerator.Data data = gen.next();
        KeyValueFileWriterFactory writerFactory = createWriterFactory(tempDir.toString(), format);
        DataFileMetaSerializer serializer = new DataFileMetaSerializer();

        RollingFileWriterImpl<KeyValue, DataFileMeta> writer =
                (RollingFileWriterImpl<KeyValue, DataFileMeta>)
                        writerFactory.createRollingMergeTreeFileWriter(0, FileSource.APPEND);
        writer.write(CloseableIterator.fromList(data.content, kv -> {}));
        writer.close();
        List<DataFileMeta> actualMetas = writer.result();

        checkRollingFiles(data.meta, actualMetas, writer.targetFileSize());

        KeyValueFileReaderFactory readerFactory =
                createReaderFactory(tempDir.toString(), format, null, null);
        assertData(
                data,
                actualMetas,
                TestKeyValueGenerator.KEY_SERIALIZER,
                TestKeyValueGenerator.DEFAULT_ROW_SERIALIZER,
                serializer,
                readerFactory,
                kv -> kv);
    }

    @RepeatedTest(10)
    public void testCleanUpForException() throws IOException {
        String failingName = UUID.randomUUID().toString();
        FailingFileIO.reset(failingName, 1, 10);
        DataFileTestDataGenerator.Data data = gen.next();
        KeyValueFileWriterFactory writerFactory =
                createWriterFactory(
                        FailingFileIO.getFailingPath(failingName, tempDir.toString()), "avro");

        try {
            FileWriter<KeyValue, ?> writer =
                    writerFactory.createRollingMergeTreeFileWriter(0, FileSource.APPEND);
            writer.write(CloseableIterator.fromList(data.content, kv -> {}));
        } catch (Throwable e) {
            if (e.getCause() != null) {
                assertThat(e)
                        .hasRootCauseExactlyInstanceOf(FailingFileIO.ArtificialException.class);
            } else {
                assertThat(e).isExactlyInstanceOf(FailingFileIO.ArtificialException.class);
            }
            Path root = new Path(tempDir.toString());
            for (FileStatus bucketStatus : LocalFileIO.create().listStatus(root)) {
                assertThat(bucketStatus.isDir()).isTrue();
                assertThat(LocalFileIO.create().listStatus(bucketStatus.getPath())).isEmpty();
            }
        }
    }

    @Test
    public void testReadKeyType() throws Exception {
        DataFileTestDataGenerator.Data data = gen.next();
        KeyValueFileWriterFactory writerFactory = createWriterFactory(tempDir.toString(), "avro");
        DataFileMetaSerializer serializer = new DataFileMetaSerializer();

        RollingFileWriter<KeyValue, DataFileMeta> writer =
                writerFactory.createRollingMergeTreeFileWriter(0, FileSource.APPEND);
        writer.write(CloseableIterator.fromList(data.content, kv -> {}));
        writer.close();
        List<DataFileMeta> actualMetas = writer.result();

        // projection: (shopId, orderId) -> (orderId)
        RowType readKeyType = KEY_TYPE.project(SpecialFields.KEY_FIELD_PREFIX + "orderId");
        KeyValueFileReaderFactory readerFactory =
                createReaderFactory(tempDir.toString(), "avro", readKeyType, null);
        InternalRowSerializer projectedKeySerializer = new InternalRowSerializer(readKeyType);
        assertData(
                data,
                actualMetas,
                projectedKeySerializer,
                TestKeyValueGenerator.DEFAULT_ROW_SERIALIZER,
                serializer,
                readerFactory,
                kv ->
                        new KeyValue()
                                .replace(
                                        GenericRow.of(kv.key().getLong(1)),
                                        kv.sequenceNumber(),
                                        kv.valueKind(),
                                        kv.value()));
    }

    @Test
    public void testReadValueType() throws Exception {
        DataFileTestDataGenerator.Data data = gen.next();
        KeyValueFileWriterFactory writerFactory = createWriterFactory(tempDir.toString(), "avro");
        DataFileMetaSerializer serializer = new DataFileMetaSerializer();

        RollingFileWriter<KeyValue, DataFileMeta> writer =
                writerFactory.createRollingMergeTreeFileWriter(0, FileSource.APPEND);
        writer.write(CloseableIterator.fromList(data.content, kv -> {}));
        writer.close();
        List<DataFileMeta> actualMetas = writer.result();

        // projection:
        // (dt, hr, shopId, orderId, itemId, priceAmount, comment) ->
        // (shopId, itemId, dt, hr)
        RowType readValueType = DEFAULT_ROW_TYPE.project("shopId", "itemId", "dt", "hr");
        KeyValueFileReaderFactory readerFactory =
                createReaderFactory(tempDir.toString(), "avro", null, readValueType);
        InternalRowSerializer projectedValueSerializer = new InternalRowSerializer(readValueType);
        assertData(
                data,
                actualMetas,
                TestKeyValueGenerator.KEY_SERIALIZER,
                projectedValueSerializer,
                serializer,
                readerFactory,
                kv ->
                        new KeyValue()
                                .replace(
                                        kv.key(),
                                        kv.sequenceNumber(),
                                        kv.valueKind(),
                                        GenericRow.of(
                                                kv.value().getInt(2),
                                                kv.value().isNullAt(4)
                                                        ? null
                                                        : kv.value().getLong(4),
                                                kv.value().getString(0),
                                                kv.value().getInt(1))));
    }

    @Test
    public void testFileSuffix(@TempDir java.nio.file.Path tempDir) throws Exception {
        RowType schema =
                RowType.of(
                        new DataType[] {new IntType(), new VarCharType(), new VarCharType()},
                        new String[] {"id", "name", "dt"});

        String format = "avro";
        KeyValueFileWriterFactory writerFactory = createWriterFactory(tempDir.toString(), format);
        Path path = writerFactory.pathFactory(0).newPath();
        assertThat(path.toString().endsWith(format)).isTrue();

        DataFilePathFactory dataFilePathFactory =
                new DataFilePathFactory(
                        new Path(tempDir + "/dt=1/bucket-1"),
                        format,
                        CoreOptions.DATA_FILE_PREFIX.defaultValue(),
                        CoreOptions.CHANGELOG_FILE_PREFIX.defaultValue(),
                        CoreOptions.FILE_SUFFIX_INCLUDE_COMPRESSION.defaultValue(),
                        CoreOptions.FILE_COMPRESSION.defaultValue(),
                        null);
        FileFormat fileFormat = FileFormat.fromIdentifier(format, new Options());
        LinkedList<DataFileMeta> toCompact = new LinkedList<>();
        CoreOptions options =
                new CoreOptions(Collections.singletonMap("metadata.stats-mode", "truncate(16)"));
        AppendOnlyWriter appendOnlyWriter =
                new AppendOnlyWriter(
                        LocalFileIO.create(),
                        IOManager.create(tempDir.toString()),
                        0,
                        fileFormat,
                        null,
                        10,
                        10,
                        10,
                        Long.MAX_VALUE,
                        schema,
                        null,
                        0,
                        new BucketedAppendCompactManager(
                                null, toCompact, null, 4, 10, 7, false, null, null), // not used
                        null,
                        false,
                        dataFilePathFactory,
                        null,
                        false,
                        false,
                        CoreOptions.FILE_COMPRESSION.defaultValue(),
                        CompressOptions.defaultOptions(),
                        new StatsCollectorFactories(options),
                        MemorySize.MAX_VALUE,
                        new FileIndexOptions(),
                        true,
                        false,
                        options.dataEvolutionEnabled(),
                        null,
                        BlobFileContext.create(schema, options),
                        FileSource.APPEND,
                        false);
        appendOnlyWriter.setMemoryPool(
                new HeapMemorySegmentPool(options.writeBufferSize(), options.pageSize()));
        appendOnlyWriter.write(
                GenericRow.of(1, BinaryString.fromString("aaa"), BinaryString.fromString("1")));
        CommitIncrement increment = appendOnlyWriter.prepareCommit(true);
        appendOnlyWriter.close();

        DataFileMeta meta = increment.newFilesIncrement().newFiles().get(0);
        assertThat(meta.fileName().endsWith(format)).isTrue();
    }

    protected KeyValueFileWriterFactory createWriterFactory(String pathStr, String format) {
        Options options = new Options();
        options.set(CoreOptions.METADATA_STATS_MODE, "FULL");
        return createWriterFactory(pathStr, format, options);
    }

    protected KeyValueFileWriterFactory createWriterFactory(
            String pathStr, String format, Options options) {
        Path path = new Path(pathStr);
        int suggestedFileSize = ThreadLocalRandom.current().nextInt(8192) + 1024;
        FileIO fileIO = FileIOFinder.find(path);

        Function<String, FileStorePathFactory> pathFactoryMap =
                format1 ->
                        new FileStorePathFactory(
                                path,
                                RowType.of(),
                                CoreOptions.PARTITION_DEFAULT_NAME.defaultValue(),
                                format1,
                                CoreOptions.DATA_FILE_PREFIX.defaultValue(),
                                CoreOptions.CHANGELOG_FILE_PREFIX.defaultValue(),
                                CoreOptions.PARTITION_GENERATE_LEGACY_NAME.defaultValue(),
                                CoreOptions.FILE_SUFFIX_INCLUDE_COMPRESSION.defaultValue(),
                                CoreOptions.FILE_COMPRESSION.defaultValue(),
                                null,
                                null,
                                CoreOptions.ExternalPathStrategy.NONE,
                                null,
                                false,
                                null);

        return KeyValueFileWriterFactory.builder(
                        fileIO,
                        0,
                        KEY_TYPE,
                        DEFAULT_ROW_TYPE,
                        // normal format will buffer changes in memory and we can't determine
                        // if the written file size is really larger than suggested, so we use a
                        // special format which flushes for every added element
                        new FlushingFileFormat(format),
                        pathFactoryMap,
                        suggestedFileSize)
                .build(BinaryRow.EMPTY_ROW, 0, new CoreOptions(options));
    }

    private KeyValueFileReaderFactory createReaderFactory(
            String pathStr, String format, RowType readKeyType, RowType readValueType) {
        return createReaderFactory(
                pathStr, ignore -> new FlushingFileFormat(format), readKeyType, readValueType);
    }

    private KeyValueFileReaderFactory createReaderFactory(
            String pathStr,
            FileFormatDiscover formatDiscover,
            RowType readKeyType,
            RowType readValueType) {
        Path path = new Path(pathStr);
        FileIO fileIO = FileIOFinder.find(path);
        FileStorePathFactory pathFactory = createNonPartFactory(path);
        KeyValueFileReaderFactory.Builder builder =
                KeyValueFileReaderFactory.builder(
                        fileIO,
                        createTestSchemaManager(path),
                        createTestSchemaManager(path).schema(0),
                        KEY_TYPE,
                        DEFAULT_ROW_TYPE,
                        formatDiscover,
                        pathFactory,
                        new TestKeyValueGenerator.TestKeyValueFieldsExtractor(),
                        new CoreOptions(new HashMap<>()));
        if (readKeyType != null) {
            builder.withReadKeyType(readKeyType);
        }
        if (readValueType != null) {
            builder.withReadValueType(readValueType);
        }
        return builder.build(BinaryRow.EMPTY_ROW, 0, DeletionVector.emptyFactory());
    }

    private void assertData(
            DataFileTestDataGenerator.Data data,
            List<DataFileMeta> actualMetas,
            InternalRowSerializer keySerializer,
            InternalRowSerializer projectedValueSerializer,
            DataFileMetaSerializer dataFileMetaSerializer,
            KeyValueFileReaderFactory readerFactory,
            Function<KeyValue, KeyValue> toExpectedKv)
            throws Exception {
        Iterator<KeyValue> expectedIterator = data.content.iterator();
        for (DataFileMeta meta : actualMetas) {
            // check the contents of data file
            CloseableIterator<KeyValue> actualKvsIterator =
                    new RecordReaderIterator<>(readerFactory.createRecordReader(meta));
            while (actualKvsIterator.hasNext()) {
                assertThat(expectedIterator.hasNext()).isTrue();
                KeyValue actualKv = actualKvsIterator.next();
                assertThat(
                                KeyValueSerializerTest.equals(
                                        toExpectedKv.apply(expectedIterator.next()),
                                        actualKv,
                                        keySerializer,
                                        projectedValueSerializer))
                        .isTrue();
                assertThat(actualKv.level()).isEqualTo(meta.level());
            }
            actualKvsIterator.close();

            // check that each data file meta is serializable
            assertThat(dataFileMetaSerializer.fromRow(dataFileMetaSerializer.toRow(meta)))
                    .isEqualTo(meta);
        }
        assertThat(expectedIterator.hasNext()).isFalse();
    }

    private void checkRollingFiles(
            DataFileMeta expected, List<DataFileMeta> actual, long suggestedFileSize) {
        // all but last file should be no smaller than suggestedFileSize
        for (int i = 0; i + 1 < actual.size(); i++) {
            assertThat(actual.get(i).fileSize() >= suggestedFileSize).isTrue();
        }

        // expected.rowCount == sum(rowCount)
        assertThat(actual.stream().mapToLong(DataFileMeta::rowCount).sum())
                .isEqualTo(expected.rowCount());

        // expected.minKey == firstFile.minKey
        assertThat(actual.get(0).minKey()).isEqualTo(expected.minKey());

        // expected.maxKey == lastFile.maxKey
        assertThat(actual.get(actual.size() - 1).maxKey()).isEqualTo(expected.maxKey());

        // check stats
        SimpleColStats[] keyStats = convertWithoutSchemaEvolution(expected.keyStats(), KEY_TYPE);
        for (int i = 0; i < KEY_TYPE.getFieldCount(); i++) {
            int idx = i;
            StatsTestUtils.checkRollingFileStats(
                    keyStats[i],
                    actual,
                    m -> convertWithoutSchemaEvolution(m.keyStats(), KEY_TYPE)[idx]);
        }
        for (int i = 0; i < DEFAULT_ROW_TYPE.getFieldCount(); i++) {
            int idx = i;
            StatsTestUtils.checkRollingFileStats(
                    convertWithoutSchemaEvolution(expected.valueStats(), DEFAULT_ROW_TYPE)[i],
                    actual,
                    m -> convertWithoutSchemaEvolution(m.valueStats(), DEFAULT_ROW_TYPE)[idx]);
        }

        // expected.minSequenceNumber == min(minSequenceNumber)
        assertThat(actual.stream().mapToLong(DataFileMeta::minSequenceNumber).min().orElse(-1))
                .isEqualTo(expected.minSequenceNumber());

        // expected.maxSequenceNumber == max(maxSequenceNumber)
        assertThat(actual.stream().mapToLong(DataFileMeta::maxSequenceNumber).max().orElse(-1))
                .isEqualTo(expected.maxSequenceNumber());

        // expected.level == eachFile.level
        for (DataFileMeta meta : actual) {
            assertThat(meta.level()).isEqualTo(expected.level());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc", "avro"})
    void testChangelogFile(String format) throws Exception {
        Options options = new Options();
        options.set(CoreOptions.METADATA_STATS_MODE, "FULL");
        options.set(CoreOptions.METADATA_STATS_COLUMNS, "comment");
        options.set(CoreOptions.DATA_FILE_THIN_MODE, true);
        options.setString("file-index.bloom-filter.columns", "comment");
        options.setString("file-index.in-manifest-threshold", "1B");

        KeyValueFileWriterFactory writerFactory =
                createWriterFactory(tempDir.toString(), format, options);

        DataFileTestDataGenerator.Data data = gen.next();
        RollingFileWriter<KeyValue, DataFileMeta> dataWriter =
                writerFactory.createRollingMergeTreeFileWriter(0, FileSource.APPEND);
        dataWriter.write(CloseableIterator.fromList(data.content, kv -> {}));
        dataWriter.close();
        List<DataFileMeta> dataFileMetas = dataWriter.result();

        assertThat(dataFileMetas)
                .isNotEmpty()
                .allSatisfy(meta -> assertThat(meta.valueStatsCols()).containsExactly("comment"));
        assertThat(
                        dataFileMetas.stream()
                                .anyMatch(
                                        meta ->
                                                meta.extraFiles().stream()
                                                        .anyMatch(
                                                                f ->
                                                                        f.endsWith(
                                                                                DataFilePathFactory
                                                                                        .INDEX_PATH_SUFFIX))))
                .isTrue();

        RollingFileWriter<KeyValue, DataFileMeta> changelogWriter =
                writerFactory.createRollingChangelogFileWriter(0);
        changelogWriter.write(CloseableIterator.fromList(data.content, kv -> {}));
        changelogWriter.close();
        List<DataFileMeta> changelogMetas = changelogWriter.result();

        assertThat(changelogMetas).isNotEmpty();
        for (DataFileMeta meta : changelogMetas) {
            if (meta.valueStatsCols() == null) {
                assertThat(meta.valueStats().minValues().getFieldCount())
                        .isEqualTo(DEFAULT_ROW_TYPE.getFieldCount());
            } else {
                assertThat(meta.valueStatsCols())
                        .contains("dt", "hr", "shopId", "orderId", "itemId", "comment");
            }
            assertThat(meta.extraFiles())
                    .noneMatch(f -> f.endsWith(DataFilePathFactory.INDEX_PATH_SUFFIX));
        }
    }

    @ParameterizedTest
    @MethodSource("valueStatsPaths")
    void testValueStatsSelection(
            String format, boolean dense, boolean clustering, boolean recordTtl, boolean thin)
            throws Exception {
        Options options = new Options();
        options.set(CoreOptions.METADATA_STATS_MODE, "full");
        options.set(CoreOptions.METADATA_STATS_COLUMNS, "comment");
        options.set(CoreOptions.METADATA_STATS_KEEP_FIRST_N_COLUMNS, 1);
        options.set(CoreOptions.METADATA_STATS_DENSE_STORE, dense);
        options.set(CoreOptions.DATA_FILE_THIN_MODE, thin);
        if (clustering) {
            options.set(CoreOptions.CLUSTERING_COLUMNS, "shopId,orderId");
        }
        if (recordTtl) {
            options.set(CoreOptions.RECORD_LEVEL_EXPIRE_TIME, Duration.ofHours(1));
            options.set(CoreOptions.RECORD_LEVEL_TIME_FIELD, "shopId");
        }
        KeyValueFileWriterFactory factory =
                createWriterFactory(tempDir.toString(), format, options);
        DataFileTestDataGenerator.Data data = gen.next();
        RollingFileWriter<KeyValue, DataFileMeta> writer =
                clustering
                        ? factory.createRollingClusteringFileWriter()
                        : factory.createRollingMergeTreeFileWriter(0, FileSource.APPEND);
        writer.write(CloseableIterator.fromList(data.content, kv -> {}));
        writer.close();
        assertThat(writer.result()).isNotEmpty();
        for (DataFileMeta meta : writer.result()) {
            assertThat(meta.keyStats().minValues().getFieldCount()).isEqualTo(2);
            assertThat(meta.keyStats().minValues().isNullAt(0)).isFalse();
            assertThat(meta.keyStats().minValues().isNullAt(1)).isFalse();
            assertThat(meta.keyStats().maxValues().isNullAt(0)).isFalse();
            assertThat(meta.keyStats().maxValues().isNullAt(1)).isFalse();
            assertThat(meta.keyStats().nullCounts().isNullAt(0)).isFalse();
            assertThat(meta.keyStats().nullCounts().isNullAt(1)).isFalse();
            assertThat(meta.keyStats().nullCounts().getLong(0)).isZero();
            assertThat(meta.keyStats().nullCounts().getLong(1)).isZero();
            if (dense) {
                assertThat(meta.valueStatsCols())
                        .containsExactly(
                                recordTtl
                                        ? new String[] {"shopId", "comment"}
                                        : new String[] {"comment"});
            } else {
                assertThat(meta.valueStatsCols()).isNull();
                assertThat(meta.valueStats().nullCounts().isNullAt(2)).isEqualTo(!recordTtl);
                assertThat(meta.valueStats().nullCounts().isNullAt(3)).isTrue();
                assertThat(meta.valueStats().minValues().isNullAt(3)).isTrue();
                assertThat(meta.valueStats().maxValues().isNullAt(3)).isTrue();
                assertThat(meta.valueStats().nullCounts().isNullAt(6)).isFalse();
            }
        }
    }

    private static Stream<Arguments> valueStatsPaths() {
        Stream.Builder<Arguments> paths = Stream.builder();
        for (String format : new String[] {"parquet", "orc", "avro"}) {
            for (boolean dense : new boolean[] {false, true}) {
                for (boolean clustering : new boolean[] {false, true}) {
                    for (boolean ttl : new boolean[] {false, true}) {
                        for (boolean thin : new boolean[] {false, true}) {
                            paths.add(Arguments.of(format, dense, clustering, ttl, thin));
                        }
                    }
                }
            }
        }
        return paths.build();
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc", "avro"})
    public void testReaderUseFileSizeFromMetadata(String format) throws Exception {
        DataFileTestDataGenerator.Data data = gen.next();
        KeyValueFileWriterFactory writerFactory = createWriterFactory(tempDir.toString(), format);
        DataFileMetaSerializer serializer = new DataFileMetaSerializer();

        RollingFileWriter<KeyValue, DataFileMeta> writer =
                writerFactory.createRollingMergeTreeFileWriter(0, FileSource.APPEND);
        writer.write(CloseableIterator.fromList(data.content, kv -> {}));
        writer.close();
        List<DataFileMeta> actualMetas = writer.result();

        KeyValueFileReaderFactory readerFactory =
                createReaderFactory(tempDir.toString(), format, null, null);
        assertData(
                data,
                actualMetas,
                TestKeyValueGenerator.KEY_SERIALIZER,
                TestKeyValueGenerator.DEFAULT_ROW_SERIALIZER,
                serializer,
                readerFactory,
                kv -> kv);
    }
}
