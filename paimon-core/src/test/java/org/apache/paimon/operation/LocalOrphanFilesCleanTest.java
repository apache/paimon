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

package org.apache.paimon.operation;

import org.apache.paimon.Changelog;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.ExternalPathStrategy;
import org.apache.paimon.Snapshot;
import org.apache.paimon.blob.ManagedBlobReferenceFile;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.DataFormatTestUtil;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestIndexTestUtils;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.manifest.ManifestSidecar;
import org.apache.paimon.mergetree.compact.ConcatRecordReader;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.ReaderSupplier;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.StreamDataTableScan;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.InternalRowPartitionComputer;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.PartitionPathUtils;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.StringUtils;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.config.Property;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.apache.paimon.utils.BranchManager.branchPath;
import static org.apache.paimon.utils.FileStorePathFactory.BUCKET_PATH_PREFIX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link LocalOrphanFilesClean}. */
public class LocalOrphanFilesCleanTest {

    private static final Random RANDOM = new Random(System.currentTimeMillis());

    @TempDir private java.nio.file.Path tempDir;
    @TempDir private java.nio.file.Path tmpExternalPath;
    private Path tablePath;
    private FileIO fileIO;
    private RowType rowType;
    private FileStoreTable table;
    private TableWriteImpl<?> write;
    private TableCommitImpl commit;
    private Path manifestDir;
    private long incrementalIdentifier;
    private List<Path> manuallyAddedFiles;

    @BeforeEach
    public void beforeEach() throws Exception {
        tablePath = new Path(tempDir.toString());
        fileIO = LocalFileIO.create();
        rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.STRING(), DataTypes.STRING()
                        },
                        new String[] {"pk", "part1", "part2", "value"});
        table = createFileStoreTable(rowType, new Options());
        String commitUser = UUID.randomUUID().toString();
        write = table.newWrite(commitUser);
        commit = table.newCommit(commitUser);
        manifestDir = new Path(tablePath, "manifest");

        incrementalIdentifier = 0;
        manuallyAddedFiles = new ArrayList<>();
    }

    @AfterEach
    public void afterEach() throws Exception {
        write.close();
        commit.close();
        TestPojo.reset();
    }

    @Test
    public void testNormallyRemovingWithExternalPath() throws Throwable {
        // recreate the table with another option
        this.write.close();
        this.commit.close();
        Options options = new Options();
        String externalPaths = "file://" + tmpExternalPath;
        options.set(CoreOptions.DATA_FILE_EXTERNAL_PATHS, externalPaths);
        options.set(
                CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY, ExternalPathStrategy.ROUND_ROBIN);
        this.table = createFileStoreTable(rowType, options);
        String commitUser = UUID.randomUUID().toString();
        write = table.newWrite(commitUser);
        commit = table.newCommit(commitUser);
        normallyRemoving(new Path(tmpExternalPath.toString()));
    }

    @Test
    public void testNormallyRemoving() throws Throwable {
        normallyRemoving(tablePath);
    }

    @Test
    void testOrphanCleanupProtectsReferencedSidecars() throws Exception {
        commit(Collections.singletonList(TestPojo.next()));
        ManifestIndexTestUtils.registerIndexReferences(
                table.store(), table.snapshotManager().latestSnapshotId());
        table.snapshotManager().invalidateCache();
        table.createTag("sidecar-tag", table.snapshotManager().latestSnapshotId());
        List<Path> sidecars = new ArrayList<>();
        List<Path> unreferenced = new ArrayList<>();
        for (ManifestFileMeta meta :
                table.store()
                        .manifestListFactory()
                        .create()
                        .readDataManifests(table.snapshotManager().latestSnapshot())) {
            Path sidecar = new Path(manifestDir, ManifestSidecar.fileName(meta));
            sidecars.add(sidecar);
            Path guessed = new Path(manifestDir, meta.fileName() + ManifestSidecar.SUFFIX);
            fileIO.newOutputStream(guessed, false).close();
            unreferenced.add(guessed);
        }
        Path orphan = new Path(manifestDir, "manifest-orphan" + ManifestSidecar.SUFFIX);
        fileIO.newOutputStream(orphan, false).close();
        new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000).clean();
        assertThat(fileIO.exists(orphan)).isFalse();
        assertThat(sidecars).isNotEmpty();
        for (Path sidecar : sidecars) {
            assertThat(fileIO.exists(sidecar)).isTrue();
        }
        for (Path guessed : unreferenced) {
            assertThat(fileIO.exists(guessed)).isFalse();
        }
    }

    @Test
    public void testKeepManagedBlobPack() throws Exception {
        commit(Collections.singletonList(TestPojo.next()));

        Path part1 = listSubDirs(tablePath, p -> p.getName().contains("=")).get(0);
        Path part2 = listSubDirs(part1, p -> p.getName().contains("=")).get(0);
        Path bucket = listSubDirs(part2, p -> p.getName().startsWith(BUCKET_PATH_PREFIX)).get(0);
        Path managedBlob =
                new Path(bucket, "orphan" + ManagedBlobReferenceFile.MANAGED_BLOB_SUFFIX);
        Path ordinaryOrphan = new Path(bucket, "orphan.avro");
        fileIO.newOutputStream(managedBlob, false).close();
        fileIO.newOutputStream(ordinaryOrphan, false).close();

        LocalOrphanFilesClean cleaner =
                new LocalOrphanFilesClean(
                        table, System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(2));
        List<Path> deleted = cleaner.clean().getDeletedFilesPath();

        assertThat(fileIO.exists(managedBlob)).isTrue();
        assertThat(fileIO.exists(ordinaryOrphan)).isFalse();
        assertThat(deleted).doesNotContain(managedBlob);
    }

    @Test
    void testProgressSpansLocalCleanup() throws Exception {
        commit(Collections.singletonList(new TestPojo(1, 0, "a", "v1")));
        Path partition = listSubDirs(tablePath, p -> p.getName().contains("=")).get(0);
        Path subPartition = listSubDirs(partition, p -> p.getName().contains("=")).get(0);
        Path bucket =
                listSubDirs(subPartition, p -> p.getName().startsWith(BUCKET_PATH_PREFIX)).get(0);
        Path orphan = new Path(bucket, "orphan.avro");
        fileIO.newOutputStream(orphan, false).close();

        List<String> messages = new CopyOnWriteArrayList<>();
        Logger logger = (Logger) LogManager.getLogger(MaintenanceProgress.class);
        Level previousLevel = logger.getLevel();
        boolean previousAdditive = logger.isAdditive();
        AbstractAppender appender =
                new AbstractAppender(
                        "local-orphan-progress-test", null, null, false, Property.EMPTY_ARRAY) {
                    @Override
                    public void append(LogEvent event) {
                        String message = event.getMessage().getFormattedMessage();
                        if (message.contains("mode=local")) {
                            messages.add(message);
                        }
                    }
                };

        try {
            Configurator.setLevel(logger.getName(), Level.INFO);
            logger.setAdditive(false);
            appender.start();
            logger.addAppender(appender);

            new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000).clean();
        } finally {
            logger.removeAppender(appender);
            appender.stop();
            Configurator.setLevel(logger.getName(), previousLevel);
            logger.setAdditive(previousAdditive);
        }

        assertThat(messages).anyMatch(message -> message.contains("event=START"));
        assertThat(messages)
                .anyMatch(
                        message ->
                                message.contains("event=PHASE_START")
                                        && message.contains("phase=[list-candidate-files]"));
        assertThat(messages)
                .anyMatch(
                        message ->
                                message.contains("event=PHASE_START")
                                        && message.contains("phase=[read-referenced-files]"));
        assertThat(messages.stream().filter(message -> message.contains("event=END")))
                .singleElement()
                .satisfies(
                        message ->
                                assertThat(message)
                                        .contains(
                                                "phase=[clean-empty-directories]",
                                                "candidate_directories_scanned=",
                                                "delete_calls_completed=",
                                                "manifests_read="));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testPartitionFilterPrunesFileEnumeration(boolean external) throws Exception {
        Path dataPath = external ? new Path(tmpExternalPath.toString()) : tablePath;
        if (external) {
            table =
                    table.copy(
                            Collections.singletonMap(
                                    CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(),
                                    dataPath.toString()));
        }
        Path selected = new Path(dataPath, "part1=1/part2=A%2FB/bucket-0/orphan");
        Path unselected = new Path(dataPath, "part1=1/part2=B/bucket-0/orphan");
        Path otherPrefix = new Path(dataPath, "part1=2/part2=A%2FB/bucket-0/orphan");
        Path metadata = new Path(manifestDir, "orphan-manifest");
        Path snapshot = new Path(tablePath, "snapshot/uncommitted");
        for (Path file : Arrays.asList(selected, unselected, otherPrefix, metadata, snapshot)) {
            fileIO.writeFile(file, "a", true);
        }

        PredicateBuilder builder = new PredicateBuilder(table.schema().logicalPartitionType());
        org.apache.paimon.predicate.Predicate filter =
                PredicateBuilder.and(
                        builder.equal(0, 1), builder.equal(1, BinaryString.fromString("A/B")));
        List<Path> listed = Collections.synchronizedList(new ArrayList<>());
        for (boolean dryRun : new boolean[] {true, false}) {
            LocalOrphanFilesClean clean =
                    new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000, dryRun) {
                        @Override
                        protected List<FileStatus> tryBestListingDirs(Path dir) {
                            listed.add(dir);
                            return super.tryBestListingDirs(dir);
                        }
                    };
            clean.withPartitionFilter(filter);
            assertThat(clean.clean().getDeletedFilesPath())
                    .extracting(path -> path.toUri().getPath())
                    .containsExactly(selected.toUri().getPath());
            assertThat(fileIO.exists(selected)).isEqualTo(dryRun);
            for (Path file : Arrays.asList(unselected, otherPrefix, metadata, snapshot)) {
                assertThat(fileIO.exists(file)).isTrue();
            }
        }
        // Equality predicates directly address the selected path, including escaped values.
        assertThat(listed).doesNotContain(dataPath, tablePath, manifestDir);
        assertThat(listed)
                .noneMatch(
                        path ->
                                path.toString().contains("part1=2")
                                        || path.toString().contains("part2=B"));
    }

    @Test
    public void testPartitionRangePrunesUnselectedDirectories() throws Exception {
        Path selected = new Path(tablePath, "part1=1/part2=A/bucket-0/orphan");
        Path unselected = new Path(tablePath, "part1=2/part2=A/bucket-0/orphan");
        Path unknownFile = new Path(tablePath, "part1=not-a-partition");
        fileIO.writeFile(selected, "a", true);
        fileIO.writeFile(unselected, "a", true);
        fileIO.writeFile(unknownFile, "a", true);
        List<Path> invalidFiles = new ArrayList<>();
        for (String value : Arrays.asList("bad-int", "", "2147483648")) {
            Path file = new Path(tablePath, "part1=" + value + "/part2=A/bucket-0/orphan");
            fileIO.writeFile(file, "a", true);
            invalidFiles.add(file);
        }
        List<Path> listed = Collections.synchronizedList(new ArrayList<>());
        LocalOrphanFilesClean clean =
                new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000) {
                    @Override
                    protected List<FileStatus> tryBestListingDirs(Path dir) {
                        listed.add(dir);
                        return super.tryBestListingDirs(dir);
                    }
                };
        clean.withPartitionFilter(
                new PredicateBuilder(table.schema().logicalPartitionType()).lessThan(0, 2));
        assertThat(clean.clean().getDeletedFilesPath())
                .extracting(path -> path.toUri().getPath())
                .containsExactly(selected.toUri().getPath());
        assertThat(fileIO.exists(unselected)).isTrue();
        assertThat(fileIO.exists(unknownFile)).isTrue();
        for (Path file : invalidFiles) {
            assertThat(fileIO.exists(file)).isTrue();
        }
        assertThat(listed).noneMatch(path -> path.toString().contains("part1=2"));
    }

    @Test
    public void testPartitionFilterDisjunctionAndNull() throws Exception {
        Path selected = new Path(tablePath, "part1=1/part2=A/bucket-0/orphan-selected");
        Path unselected = new Path(tablePath, "part1=2/part2=A/bucket-0/orphan");
        Path nullPartition =
                new Path(
                        tablePath,
                        "part1=3/part2="
                                + table.coreOptions().partitionDefaultName()
                                + "/bucket-0/orphan-null");
        for (Path file : Arrays.asList(selected, unselected, nullPartition)) {
            fileIO.writeFile(file, "a", true);
        }
        PredicateBuilder builder = new PredicateBuilder(table.schema().logicalPartitionType());
        LocalOrphanFilesClean clean =
                new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000);
        clean.withPartitionFilter(
                PredicateBuilder.or(
                        PredicateBuilder.and(
                                builder.lessThan(0, 2),
                                builder.equal(1, BinaryString.fromString("A"))),
                        PredicateBuilder.and(builder.greaterThan(0, 2), builder.isNull(1))));
        assertThat(clean.clean().getDeletedFilesPath())
                .extracting(path -> path.toUri().getPath())
                .containsExactlyInAnyOrder(
                        selected.toUri().getPath(), nullPartition.toUri().getPath());
        assertThat(fileIO.exists(unselected)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testPartitionFilterWithDateNames(boolean legacy) throws Exception {
        Path path = new Path(tablePath, "dates");
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.PARTITION_GENERATE_LEGACY_NAME.key(), Boolean.toString(legacy));
        RowType dateType = RowType.of(new DataType[] {DataTypes.DATE()}, new String[] {"dt"});
        TableSchema schema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(fileIO, path),
                        new Schema(
                                dateType.getFields(),
                                Collections.singletonList("dt"),
                                Collections.emptyList(),
                                options,
                                ""));
        FileStoreTable dateTable = FileStoreTableFactory.create(fileIO, path, schema);
        int day = 20000;
        String selectedValue = legacy ? "20000" : java.time.LocalDate.ofEpochDay(day).toString();
        String unselectedValue =
                legacy ? "20001" : java.time.LocalDate.ofEpochDay(day + 1).toString();
        Path selected = new Path(path, "dt=" + selectedValue + "/bucket-0/orphan");
        Path unselected = new Path(path, "dt=" + unselectedValue + "/bucket-0/orphan");
        Path invalid = new Path(path, "dt=bad-date/bucket-0/orphan");
        fileIO.writeFile(unselected, "a", true);
        fileIO.writeFile(invalid, "a", true);
        PredicateBuilder builder = new PredicateBuilder(dateTable.schema().logicalPartitionType());
        for (org.apache.paimon.predicate.Predicate filter :
                Arrays.asList(builder.equal(0, day), builder.lessThan(0, day + 1))) {
            fileIO.writeFile(selected, "a", true);
            LocalOrphanFilesClean clean =
                    new LocalOrphanFilesClean(dateTable, System.currentTimeMillis() + 2000);
            clean.withPartitionFilter(filter);
            assertThat(clean.clean().getDeletedFileCount()).isEqualTo(1);
            assertThat(fileIO.exists(selected)).isFalse();
            assertThat(fileIO.exists(unselected)).isTrue();
            assertThat(fileIO.exists(invalid)).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"Asia/Shanghai", "America/Los_Angeles"})
    public void testPartitionFilterWithLocalZonedTimestamps(String zone) throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone(zone));
            for (boolean legacy : new boolean[] {true, false}) {
                Path path = new Path(tablePath, "timestamps-" + legacy);
                RowType type =
                        RowType.of(
                                new DataType[] {DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)},
                                new String[] {"ts"});
                Map<String, String> options =
                        Collections.singletonMap(
                                CoreOptions.PARTITION_GENERATE_LEGACY_NAME.key(),
                                Boolean.toString(legacy));
                TableSchema schema =
                        SchemaUtils.forceCommit(
                                new FileSystemSchemaManager(fileIO, path),
                                new Schema(
                                        type.getFields(),
                                        Collections.singletonList("ts"),
                                        Collections.emptyList(),
                                        options,
                                        ""));
                FileStoreTable timestampTable = FileStoreTableFactory.create(fileIO, path, schema);
                InternalRowPartitionComputer computer =
                        new InternalRowPartitionComputer(
                                timestampTable.coreOptions().partitionDefaultName(),
                                type,
                                new String[] {"ts"},
                                legacy);
                Timestamp value =
                        Timestamp.fromInstant(
                                java.time.Instant.parse("2026-12-10T00:00:00.123456Z"));
                List<Path> files = new ArrayList<>();
                for (long offset : new long[] {-3_600_000, 0, 3_600_000}) {
                    Timestamp timestamp =
                            Timestamp.fromEpochMillis(
                                    value.getMillisecond() + offset, value.getNanoOfMillisecond());
                    files.add(
                            new Path(
                                    new Path(
                                            path,
                                            PartitionPathUtils.generatePartitionPath(
                                                    computer.generatePartValues(
                                                            GenericRow.of(timestamp)))),
                                    "bucket-0/orphan-" + offset));
                }
                PredicateBuilder builder = new PredicateBuilder(type);
                for (org.apache.paimon.predicate.Predicate filter :
                        Arrays.asList(builder.equal(0, value), builder.lessOrEqual(0, value))) {
                    for (Path file : files) {
                        fileIO.writeFile(file, "a", true);
                    }
                    LocalOrphanFilesClean clean =
                            new LocalOrphanFilesClean(
                                    timestampTable, System.currentTimeMillis() + 2000);
                    clean.withPartitionFilter(filter);
                    assertThat(clean.clean().getDeletedFilesPath())
                            .extracting(file -> file.toUri().getPath())
                            .containsExactlyInAnyOrderElementsOf(
                                    (filter.equals(builder.equal(0, value))
                                                    ? Collections.singletonList(files.get(1))
                                                    : files.subList(0, 2))
                                            .stream()
                                                    .map(file -> file.toUri().getPath())
                                                    .collect(Collectors.toList()));
                    assertThat(fileIO.exists(files.get(2))).isTrue();
                }
            }
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    public void testPartitionFilterRejectsBlankLiterals() throws Exception {
        Path file = new Path(tablePath, "part1=1/part2=__DEFAULT_PARTITION__/bucket-0/orphan");
        fileIO.writeFile(file, "a", true);
        PredicateBuilder builder = new PredicateBuilder(table.schema().logicalPartitionType());
        for (String blank : Arrays.asList("", " ", "\t")) {
            org.apache.paimon.predicate.Predicate equal =
                    builder.equal(1, BinaryString.fromString(blank));
            for (org.apache.paimon.predicate.Predicate filter :
                    Arrays.asList(
                            equal,
                            PredicateBuilder.or(builder.equal(0, 1), equal),
                            PredicateBuilder.and(builder.equal(0, 1), equal),
                            builder.in(
                                    1,
                                    Arrays.asList(
                                            BinaryString.fromString("A"),
                                            BinaryString.fromString(blank))))) {
                LocalOrphanFilesClean clean =
                        new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000);
                assertThatThrownBy(() -> clean.withPartitionFilter(filter))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("Blank string partition literals");
                assertThat(fileIO.exists(file)).isTrue();
            }
        }
    }

    @Test
    public void testPartitionFilterEmptyDirectories() throws Exception {
        Path selected = new Path(tablePath, "part1=1/part2=A");
        Path unselected = new Path(tablePath, "part1=2/part2=A");
        Path recent = new Path(tablePath, "part1=1/part2=B");
        for (Path dir : Arrays.asList(selected, unselected, recent)) {
            fileIO.mkdirs(dir);
        }
        long cutoff = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(1);
        for (Path dir : Arrays.asList(selected, unselected)) {
            Files.setLastModifiedTime(
                    java.nio.file.Paths.get(dir.toUri().getPath()),
                    FileTime.fromMillis(cutoff - 1000));
        }
        PredicateBuilder builder = new PredicateBuilder(table.schema().logicalPartitionType());
        for (org.apache.paimon.predicate.Predicate filter :
                Arrays.asList(
                        builder.equal(0, 1),
                        PredicateBuilder.and(
                                builder.equal(0, 1),
                                builder.equal(1, BinaryString.fromString("A"))))) {
            fileIO.mkdirs(selected);
            Files.setLastModifiedTime(
                    java.nio.file.Paths.get(selected.toUri().getPath()),
                    FileTime.fromMillis(cutoff - 1000));
            for (boolean dryRun : new boolean[] {true, false}) {
                LocalOrphanFilesClean clean = new LocalOrphanFilesClean(table, cutoff, dryRun);
                clean.withPartitionFilter(filter);
                assertThat(clean.clean().getDeletedFileCount()).isZero();
                assertThat(fileIO.exists(selected)).isEqualTo(dryRun);
                assertThat(fileIO.exists(unselected)).isTrue();
                assertThat(fileIO.exists(recent)).isTrue();
            }
        }
        LocalOrphanFilesClean absent = new LocalOrphanFilesClean(table, cutoff);
        absent.withPartitionFilter(
                PredicateBuilder.and(
                        builder.equal(0, 99), builder.equal(1, BinaryString.fromString("A"))));
        assertThat(absent.clean().getDeletedFileCount()).isZero();
        assertThat(fileIO.exists(tablePath)).isTrue();
    }

    public void normallyRemoving(Path dataPath) throws Throwable {
        int commitTimes = 30;
        List<List<TestPojo>> committedData = new ArrayList<>();
        Map<Long, List<TestPojo>> snapshotData = new HashMap<>();

        SnapshotManager snapshotManager = table.snapshotManager();
        writeData(snapshotManager, committedData, snapshotData, new HashMap<>(), commitTimes);

        // randomly create tags
        List<String> allTags = new ArrayList<>();
        int snapshotCount = (int) snapshotManager.snapshotCount();
        for (int i = 1; i <= snapshotCount; i++) {
            if (RANDOM.nextBoolean()) {
                String tagName = "tag" + i;
                table.createTag(tagName, i);
                allTags.add(tagName);
            }
        }

        // create branch1 by tag
        table.createBranch("branch1", allTags.get(0));

        // generate non used files
        int shouldBeDeleted = generateUnUsedFile(dataPath);
        assertThat(manuallyAddedFiles.size()).isEqualTo(shouldBeDeleted);

        // randomly expire snapshots
        int expired = RANDOM.nextInt(snapshotCount / 2);
        expired = expired == 0 ? 1 : expired;
        Options expireOptions = new Options();
        expireOptions.set(CoreOptions.SNAPSHOT_EXPIRE_LIMIT, snapshotCount);
        expireOptions.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN, snapshotCount - expired);
        expireOptions.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX, snapshotCount - expired);
        table.copy(expireOptions.toMap()).newCommit("").expireSnapshots();

        // randomly delete tags
        List<String> deleteTags = Collections.emptyList();
        deleteTags = randomlyPick(allTags);
        for (String tagName : deleteTags) {
            table.deleteTag(tagName);
        }

        // first check, nothing will be deleted because the default olderThan interval is 1 day
        LocalOrphanFilesClean orphanFilesClean = new LocalOrphanFilesClean(table);
        assertThat(orphanFilesClean.clean().getDeletedFilesPath().size()).isEqualTo(0);

        // second check
        orphanFilesClean =
                new LocalOrphanFilesClean(
                        table, System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(2));
        List<Path> deleted = orphanFilesClean.clean().getDeletedFilesPath();
        try {
            validate(deleted, snapshotData, new HashMap<>());
        } catch (Throwable t) {
            String tableOptions = "Table options:\n" + table.options();

            String committed = "Committed data:";
            for (int i = 0; i < committedData.size(); i++) {
                String insertValues =
                        committedData.get(i).stream()
                                .map(TestPojo::toInsertValueString)
                                .collect(Collectors.joining(","));
                committed = String.format("%s\n%d:{%s}", committed, i, insertValues);
            }

            String snapshot = "Snapshot expired: " + expired;

            String tag =
                    String.format(
                            "Tags: created{%s}; deleted{%s}",
                            String.join(",", allTags), String.join(",", deleteTags));

            String addedFile =
                    "Manually added file:\n"
                            + manuallyAddedFiles.stream()
                                    .map(Path::toString)
                                    .collect(Collectors.joining("\n"));

            throw new Exception(
                    String.format(
                            "%s\n%s\n%s\n%s\n%s",
                            tableOptions, committed, snapshot, tag, addedFile),
                    t);
        }
    }

    @Test
    public void testNormallyRemovingMixedWithExternalPath() throws Throwable {
        int commitTimes = 30;
        List<List<TestPojo>> committedData = new ArrayList<>();
        Map<Long, List<TestPojo>> snapshotData = new HashMap<>();

        SnapshotManager snapshotManager = table.snapshotManager();
        // 1. write data to the warehouse path
        writeData(snapshotManager, committedData, snapshotData, new HashMap<>(), commitTimes);

        // 2. write data to the external path
        this.write.close();
        this.commit.close();
        String externalPaths = "file://" + tmpExternalPath;
        table.options().put(CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(), externalPaths);
        table.options().put(CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY.key(), "round-robin");
        table = table.copy(table.options());

        String commitUser = UUID.randomUUID().toString();
        write = table.newWrite(commitUser);
        commit = table.newCommit(commitUser);
        snapshotManager = table.snapshotManager();
        writeData(snapshotManager, committedData, snapshotData, new HashMap<>(), commitTimes);

        // randomly create tags
        List<String> allTags = new ArrayList<>();
        int snapshotCount = (int) snapshotManager.snapshotCount();
        for (int i = 1; i <= snapshotCount; i++) {
            if (RANDOM.nextBoolean()) {
                String tagName = "tag" + i;
                table.createTag(tagName, i);
                allTags.add(tagName);
            }
        }

        // create branch1 by tag
        table.createBranch("branch1", allTags.get(0));

        // generate non used files
        int shouldBeDeleted = generateUnUsedFile(tablePath);
        shouldBeDeleted += generateUnUsedFile(new Path(tmpExternalPath.toString()));
        assertThat(manuallyAddedFiles.size()).isEqualTo(shouldBeDeleted);

        // randomly expire snapshots
        int expired = RANDOM.nextInt(snapshotCount / 2);
        expired = expired == 0 ? 1 : expired;
        Options expireOptions = new Options();
        expireOptions.set(CoreOptions.SNAPSHOT_EXPIRE_LIMIT, snapshotCount);
        expireOptions.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN, snapshotCount - expired);
        expireOptions.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX, snapshotCount - expired);
        table.copy(expireOptions.toMap()).newCommit("").expireSnapshots();

        // randomly delete tags
        List<String> deleteTags = Collections.emptyList();
        deleteTags = randomlyPick(allTags);
        for (String tagName : deleteTags) {
            table.deleteTag(tagName);
        }

        // first check, nothing will be deleted because the default olderThan interval is 1 day
        LocalOrphanFilesClean orphanFilesClean = new LocalOrphanFilesClean(table);
        assertThat(orphanFilesClean.clean().getDeletedFilesPath().size()).isEqualTo(0);

        // second check
        orphanFilesClean =
                new LocalOrphanFilesClean(
                        table, System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(2));
        List<Path> deleted = orphanFilesClean.clean().getDeletedFilesPath();
        try {
            validate(deleted, snapshotData, new HashMap<>());
        } catch (Throwable t) {
            String tableOptions = "Table options:\n" + table.options();

            String committed = "Committed data:";
            for (int i = 0; i < committedData.size(); i++) {
                String insertValues =
                        committedData.get(i).stream()
                                .map(TestPojo::toInsertValueString)
                                .collect(Collectors.joining(","));
                committed = String.format("%s\n%d:{%s}", committed, i, insertValues);
            }

            String snapshot = "Snapshot expired: " + expired;

            String tag =
                    String.format(
                            "Tags: created{%s}; deleted{%s}",
                            String.join(",", allTags), String.join(",", deleteTags));

            String addedFile =
                    "Manually added file:\n"
                            + manuallyAddedFiles.stream()
                                    .map(Path::toString)
                                    .collect(Collectors.joining("\n"));

            throw new Exception(
                    String.format(
                            "%s\n%s\n%s\n%s\n%s",
                            tableOptions, committed, snapshot, tag, addedFile),
                    t);
        }
    }

    private void validate(
            List<Path> deleteFiles,
            Map<Long, List<TestPojo>> snapshotData,
            Map<Long, List<InternalRow>> changelogData)
            throws Exception {
        // Deleted tags can leave additional orphan files beyond the manually added ones.
        assertThat(deleteFiles.stream().map(p -> p.toUri().getPath()))
                .containsAll(
                        manuallyAddedFiles.stream()
                                .map(p -> p.toUri().getPath())
                                .collect(Collectors.toList()));
        for (Path path : deleteFiles) {
            assertThat(fileIO.exists(path)).as("Deleted orphan file %s", path).isFalse();
        }

        Set<Snapshot> snapshots = new HashSet<>();
        table.snapshotManager().snapshots().forEachRemaining(snapshots::add);
        snapshots.addAll(table.tagManager().taggedSnapshots());
        List<Snapshot> sorted =
                snapshots.stream()
                        .sorted(Comparator.comparingLong(Snapshot::id))
                        .collect(Collectors.toList());

        for (Snapshot snapshot : sorted) {
            try {
                validateSnapshot(snapshot, snapshotData.get(snapshot.id()));
            } catch (Exception e) {
                throw new Exception("Failed to validate snapshot " + snapshot.id(), e);
            }
        }
        // validate changelog
        if (table.coreOptions().changelogProducer() == CoreOptions.ChangelogProducer.INPUT) {
            List<Changelog> changelogs = new ArrayList<>();
            table.changelogManager().changelogs().forEachRemaining(changelogs::add);
            validateChangelog(
                    changelogs.stream()
                            .sorted(Comparator.comparingLong(Changelog::id))
                            .collect(Collectors.toList()),
                    changelogData);
        }
    }

    private void validateChangelog(
            List<Changelog> changelogs, Map<Long, List<InternalRow>> changelogData)
            throws Exception {
        Preconditions.checkArgument(!changelogs.isEmpty(), "The changelogs should not be empty!");
        FileStoreTable scanTable =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.SCAN_SNAPSHOT_ID.key(),
                                String.valueOf(changelogs.get(0).id())));
        Long max =
                changelogData.keySet().stream()
                        .max(Comparator.comparingLong(Long::longValue))
                        .get();
        StreamDataTableScan scan = scanTable.newStreamScan();
        TreeMap<Long, List<InternalRow>> data = new TreeMap<>(changelogData);
        // clear the data < the smallest changelog data.
        data.headMap(changelogs.get(0).id()).clear();

        // initial plan
        scan.plan();
        Long id = changelogs.get(0).id();
        while (id <= max) {
            List<Split> splits = scan.plan().splits();
            if (!splits.isEmpty()) {
                List<ReaderSupplier<InternalRow>> readers = new ArrayList<>();
                for (Split split : splits) {
                    readers.add(() -> scanTable.newRead().createReader(split));
                }
                RecordReader<InternalRow> recordReader = ConcatRecordReader.create(readers);
                RecordReaderIterator<InternalRow> iterator =
                        new RecordReaderIterator<>(recordReader);
                List<String> result = new ArrayList<>();
                while (iterator.hasNext()) {
                    InternalRow rowData = iterator.next();
                    result.add(DataFormatTestUtil.internalRowToString(rowData, rowType));
                }
                iterator.close();
                id = scan.checkpoint();

                List<InternalRow> batch = data.remove(id - 1);
                assertThat(result.stream().sorted().collect(Collectors.joining("\n")))
                        .isEqualTo(
                                batch.stream()
                                        .map(
                                                d ->
                                                        DataFormatTestUtil.internalRowToString(
                                                                d, rowType))
                                        .sorted()
                                        .collect(Collectors.joining("\n")));
            } else {
                id = scan.checkpoint();
            }
        }
        Assertions.assertThat(data.values().stream().allMatch(List::isEmpty)).isTrue();
    }

    private void validateSnapshot(Snapshot snapshot, List<TestPojo> data) throws Exception {
        List<Split> splits = table.newSnapshotReader().withSnapshot(snapshot).read().splits();
        List<ReaderSupplier<InternalRow>> readers = new ArrayList<>();
        for (Split split : splits) {
            readers.add(() -> table.newRead().createReader(split));
        }
        RecordReader<InternalRow> recordReader = ConcatRecordReader.create(readers);
        RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(recordReader);
        List<String> result = new ArrayList<>();
        while (iterator.hasNext()) {
            InternalRow rowData = iterator.next();
            result.add(DataFormatTestUtil.toStringNoRowKind(rowData, rowType));
        }
        iterator.close();

        assertThat(result).containsExactlyInAnyOrderElementsOf(TestPojo.formatData(data));
    }

    @ValueSource(strings = {"none", "input"})
    @ParameterizedTest(name = "changelog-producer = {0}")
    public void testCleanOrphanFilesWithChangelogDecoupled(String changelogProducer)
            throws Exception {
        Options options = new Options();
        options.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX, 15);
        options.set(CoreOptions.CHANGELOG_NUM_RETAINED_MAX, 20);
        options.set(CoreOptions.CHANGELOG_PRODUCER.key(), changelogProducer);
        cleanOrphanFilesWithChangelogDecoupled(tablePath, options);
    }

    @ValueSource(strings = {"none", "input"})
    @ParameterizedTest(name = "changelog-producer = {0}")
    public void testCleanOrphanFilesWithChangelogDecoupledWithExternalPath(String changelogProducer)
            throws Exception {
        Options options = new Options();
        options.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX, 15);
        options.set(CoreOptions.CHANGELOG_NUM_RETAINED_MAX, 20);
        options.set(CoreOptions.CHANGELOG_PRODUCER.key(), changelogProducer);
        String externalPaths = "file://" + tmpExternalPath;
        options.set(CoreOptions.DATA_FILE_EXTERNAL_PATHS, externalPaths);
        options.set(
                CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY, ExternalPathStrategy.ROUND_ROBIN);
        cleanOrphanFilesWithChangelogDecoupled(new Path(tmpExternalPath.toString()), options);
    }

    public void cleanOrphanFilesWithChangelogDecoupled(Path dataPath, Options options)
            throws Exception {
        // recreate the table with another option
        this.write.close();
        this.commit.close();
        int commitTimes = 30;
        FileStoreTable table = createFileStoreTable(rowType, options);
        String commitUser = UUID.randomUUID().toString();
        this.table = table;
        write = table.newWrite(commitUser);
        commit = table.newCommit(commitUser);

        List<List<TestPojo>> committedData = new ArrayList<>();
        Map<Long, List<TestPojo>> snapshotData = new HashMap<>();
        Map<Long, List<InternalRow>> changelogData = new HashMap<>();

        SnapshotManager snapshotManager = table.snapshotManager();
        writeData(snapshotManager, committedData, snapshotData, changelogData, commitTimes);

        // create empty branch with same schema
        table.createBranch("branch1");

        // generate non used files
        int shouldBeDeleted = generateUnUsedFile(dataPath);
        assertThat(manuallyAddedFiles.size()).isEqualTo(shouldBeDeleted);

        // first check, nothing will be deleted because the default olderThan interval is 1 day
        LocalOrphanFilesClean orphanFilesClean = new LocalOrphanFilesClean(table);
        assertThat(orphanFilesClean.clean().getDeletedFilesPath().size()).isEqualTo(0);

        // second check
        orphanFilesClean =
                new LocalOrphanFilesClean(
                        table, System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(2));
        List<Path> deleted = orphanFilesClean.clean().getDeletedFilesPath();
        validate(deleted, snapshotData, changelogData);
    }

    @Test
    public void testPreservesManifestExtraFiles() throws Exception {
        commit(generateData());
        SnapshotManager snapshotManager = table.snapshotManager();
        Snapshot snapshot = snapshotManager.latestSnapshot();
        ManifestList manifestList = table.store().manifestListFactory().create();
        List<ManifestFileMeta> manifests = manifestList.read(snapshot.deltaManifestList());
        ManifestFileMeta meta = manifests.get(0);
        String extraFile = "manifest-extra";
        manifests.set(
                0,
                new ManifestFileMeta(
                        meta.fileName(),
                        meta.fileSize(),
                        meta.numAddedFiles(),
                        meta.numDeletedFiles(),
                        meta.partitionStats(),
                        meta.schemaId(),
                        meta.minBucket(),
                        meta.maxBucket(),
                        meta.minLevel(),
                        meta.maxLevel(),
                        meta.minRowId(),
                        meta.maxRowId(),
                        null,
                        Collections.singletonList(extraFile)));
        Pair<String, Long> newManifestList = manifestList.write(manifests);
        ObjectNode node =
                (ObjectNode) JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.readTree(snapshot.toJson());
        node.put("deltaManifestList", newManifestList.getKey());
        node.put("deltaManifestListSize", newManifestList.getValue());
        fileIO.overwriteFileUtf8(snapshotManager.snapshotPath(snapshot.id()), node.toString());
        snapshotManager.invalidateCache();

        Path extraPath = new Path(manifestDir, extraFile);
        Path orphanPath = new Path(manifestDir, "orphan-extra");
        fileIO.writeFile(extraPath, "extra file, not an Avro manifest", true);
        fileIO.writeFile(orphanPath, "orphan", true);

        LocalOrphanFilesClean cleaner =
                new LocalOrphanFilesClean(
                        table, System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(2));
        List<Path> deleted = cleaner.clean().getDeletedFilesPath();
        assertThat(deleted)
                .extracting(Path::getName)
                .contains(orphanPath.getName())
                .doesNotContain(extraFile);
        assertThat(fileIO.exists(extraPath)).isTrue();
        assertThat(fileIO.exists(orphanPath)).isFalse();
    }

    /** Manually make a FileNotFoundException to simulate snapshot expire while clean. */
    @Test
    public void testAbnormallyRemoving() throws Exception {
        // generate randomly number of snapshots
        int num = RANDOM.nextInt(5) + 1;
        for (int i = 0; i < num; i++) {
            commit(generateData());
        }

        // randomly delete a manifest file of snapshot 1
        SnapshotManager snapshotManager = table.snapshotManager();
        Snapshot snapshot1 = snapshotManager.snapshot(1);

        List<Path> manifests = new ArrayList<>();
        ManifestList manifestList = table.store().manifestListFactory().create();
        FileStorePathFactory pathFactory = table.store().pathFactory();
        manifestList
                .readAllManifests(snapshot1)
                .forEach(m -> manifests.add(pathFactory.toManifestFilePath(m.fileName())));

        Path manifest = manifests.get(RANDOM.nextInt(manifests.size()));
        fileIO.deleteQuietly(manifest);

        LocalOrphanFilesClean orphanFilesClean =
                new LocalOrphanFilesClean(
                        table, System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(2));
        assertThat(orphanFilesClean.clean().getDeletedFilesPath().size()).isGreaterThan(0);
    }

    @Test
    public void testRemovingEmptyDirectories() throws Exception {
        List<List<TestPojo>> committedData = new ArrayList<>();
        Map<Long, List<TestPojo>> snapshotData = new HashMap<>();
        SnapshotManager snapshotManager = table.snapshotManager();
        writeData(snapshotManager, committedData, snapshotData, new HashMap<>(), 1);

        Path emptyDirectory1 = new Path(tablePath.toString(), "part1=1/part2=2/bucket-0");
        Path emptyDirectory2 = new Path(tablePath.toString(), "part1=1/part2=2/bucket-1");
        fileIO.mkdirs(emptyDirectory1);
        fileIO.mkdirs(emptyDirectory2);
        assertThat(fileIO.exists(emptyDirectory1)).isTrue();
        assertThat(fileIO.exists(emptyDirectory2)).isTrue();

        Files.setLastModifiedTime(
                tempDir.resolve("part1=1/part2=2/bucket-0"),
                FileTime.fromMillis(System.currentTimeMillis() - TimeUnit.DAYS.toMillis(2)));
        Files.setLastModifiedTime(
                tempDir.resolve("part1=1/part2=2/bucket-1"),
                FileTime.fromMillis(System.currentTimeMillis() - TimeUnit.DAYS.toMillis(2)));

        LocalOrphanFilesClean orphanFilesClean = new LocalOrphanFilesClean(table);
        List<Path> deleted = orphanFilesClean.clean().getDeletedFilesPath();
        assertThat(fileIO.exists(emptyDirectory1)).isFalse();
        assertThat(fileIO.exists(emptyDirectory2)).isFalse();

        validate(deleted, snapshotData, new HashMap<>());
    }

    @Test
    void testEmptyPartitionDirectories() throws Exception {
        commit(Collections.singletonList(new TestPojo(1, 0, "a", "v1")));
        commit(Collections.singletonList(new TestPojo(2, 0, "b", "v2")));

        Path partitionPath1 = new Path(tablePath, "part1=0/part2=a");
        Path partitionPath2 = new Path(tablePath, "part1=0/part2=b");
        assertThat(fileIO.exists(partitionPath1)).isTrue();
        assertThat(fileIO.exists(partitionPath2)).isTrue();

        FileStatus[] partition2Files = fileIO.listStatus(partitionPath2);
        assertThat(partition2Files).isNotEmpty();
        for (FileStatus file : partition2Files) {
            if (file.isDir() && file.getPath().getName().startsWith("bucket-")) {
                FileStatus[] bucketFiles = fileIO.listStatus(file.getPath());
                for (FileStatus bucketFile : bucketFiles) {
                    fileIO.deleteQuietly(bucketFile.getPath());
                }
                fileIO.deleteQuietly(file.getPath());
            }
        }
        assertThat(fileIO.listStatus(partitionPath2)).isEmpty();
        assertThat(fileIO.exists(partitionPath2)).isTrue();

        Path emptyNonLeafPartitionPath = new Path(tablePath, "part1=1");
        fileIO.mkdirs(emptyNonLeafPartitionPath);

        long oldTime = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(2);
        Files.setLastModifiedTime(tempDir.resolve("part1=0/part2=b"), FileTime.fromMillis(oldTime));
        Files.setLastModifiedTime(tempDir.resolve("part1=1"), FileTime.fromMillis(oldTime));

        LocalOrphanFilesClean orphanFilesClean = new LocalOrphanFilesClean(table);
        orphanFilesClean.clean();

        assertThat(fileIO.exists(partitionPath2))
                .as("Empty partition (no bucket subdirs) is cleaned by orphan files clean.")
                .isFalse();
        assertThat(fileIO.exists(emptyNonLeafPartitionPath))
                .as(
                        "Empty non-leaf partition dir (e.g. part1=1 with no part2) is cleaned by orphan files clean.")
                .isFalse();
        assertThat(fileIO.exists(partitionPath1)).isTrue();

        Path recentEmptyPath = new Path(tablePath, "part1=2");
        fileIO.mkdirs(recentEmptyPath);
        long cutoffMs = System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(2);
        LocalOrphanFilesClean cleanRecent = new LocalOrphanFilesClean(table, cutoffMs, false);
        cleanRecent.clean();
        assertThat(fileIO.exists(recentEmptyPath))
                .as("Recent empty partition dir must not be deleted (age safeguard).")
                .isTrue();
    }

    @Test
    void testDirectoriesNotTreatedAsOrphanCandidates() throws Exception {
        commit(Collections.singletonList(new TestPojo(1, 0, "a", "v1")));

        Path partitionPath = new Path(tablePath, "part1=0/part2=a");
        Path bucketPath =
                listSubDirs(partitionPath, p -> p.getName().startsWith(BUCKET_PATH_PREFIX)).get(0);
        assertThat(fileIO.listStatus(bucketPath)).isNotEmpty();

        Path subdirInBucket = new Path(bucketPath, "orphan-subdir");
        fileIO.mkdirs(subdirInBucket);
        fileIO.tryToWriteAtomic(new Path(subdirInBucket, "stale-file.tmp"), "data");

        String bucketName = bucketPath.getName();
        long oldTime = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(2);
        Files.setLastModifiedTime(
                tempDir.resolve("part1=0/part2=a/" + bucketName + "/orphan-subdir"),
                FileTime.fromMillis(oldTime));

        LocalOrphanFilesClean orphanFilesClean =
                new LocalOrphanFilesClean(table, System.currentTimeMillis());
        CleanOrphanFilesResult result = orphanFilesClean.clean();

        assertThat(result.getDeletedFilesPath())
                .noneMatch(p -> p.toString().contains("orphan-subdir"));
        assertThat(fileIO.exists(bucketPath)).isTrue();
        assertThat(fileIO.listStatus(bucketPath).length).isGreaterThanOrEqualTo(1);
    }

    @Test
    void testDirectoryInSnapshotDirNotTreatedAsCandidate() throws Exception {
        commit(Collections.singletonList(new TestPojo(1, 0, "a", "v1")));

        Path snapshotDir = new Path(tablePath, "snapshot");
        assertThat(fileIO.exists(snapshotDir)).isTrue();

        Path unknownDir = new Path(snapshotDir, "UNKNOWN-stale-dir");
        fileIO.mkdirs(unknownDir);

        long oldTime = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(2);
        Files.setLastModifiedTime(
                tempDir.resolve("snapshot/UNKNOWN-stale-dir"), FileTime.fromMillis(oldTime));

        LocalOrphanFilesClean orphanFilesClean =
                new LocalOrphanFilesClean(table, System.currentTimeMillis());
        CleanOrphanFilesResult result = orphanFilesClean.clean();

        assertThat(result.getDeletedFilesPath())
                .noneMatch(p -> p.toString().contains("UNKNOWN-stale-dir"));
        assertThat(fileIO.exists(unknownDir)).isTrue();
    }

    private void writeData(
            SnapshotManager snapshotManager,
            List<List<TestPojo>> committedData,
            Map<Long, List<TestPojo>> snapshotData,
            Map<Long, List<InternalRow>> changelogData,
            int commitTimes)
            throws Exception {
        // first snapshot
        Long latestSnapshotId = snapshotManager.latestSnapshotId();
        List<TestPojo> data = generateData();
        commit(data);
        committedData.add(data);
        List<TestPojo> current = new ArrayList<>();
        if (latestSnapshotId != null) {
            current.addAll(snapshotData.get(latestSnapshotId));
        }
        current.addAll(data);
        recordSnapshotData(current, snapshotData, snapshotManager);
        recordChangelogData(new ArrayList<>(), current, changelogData, snapshotManager);

        // randomly generate data
        for (int i = 1; i <= commitTimes; i++) {
            List<TestPojo> previous =
                    new ArrayList<>(snapshotData.get(snapshotManager.latestSnapshotId()));
            // randomly update
            if (RANDOM.nextBoolean()) {
                List<TestPojo> toBeUpdated = randomlyPick(previous);
                List<TestPojo> updateAfter = commitUpdate(toBeUpdated);
                committedData.add(updateAfter);

                previous.removeAll(toBeUpdated);
                previous.addAll(updateAfter);
                recordSnapshotData(previous, snapshotData, snapshotManager);
                recordChangelogData(toBeUpdated, updateAfter, changelogData, snapshotManager);
            } else {
                current = generateData();
                commit(current);
                committedData.add(current);

                recordChangelogData(new ArrayList<>(), current, changelogData, snapshotManager);
                current.addAll(previous);
                recordSnapshotData(current, snapshotData, snapshotManager);
            }
        }
    }

    private int generateUnUsedFile(Path dataPath) throws Exception {
        int shouldBeDeleted = 0;
        int fileNum = RANDOM.nextInt(10);
        fileNum = fileNum == 0 ? 1 : fileNum;

        // snapshot
        addNonUsedFiles(
                new Path(tablePath, "snapshot"), fileNum, Collections.singletonList("UNKNOWN"));

        shouldBeDeleted += fileNum;

        // changelog
        addNonUsedFiles(
                new Path(tablePath, "changelog"), fileNum, Collections.singletonList("UNKNOWN"));

        shouldBeDeleted += fileNum;

        // data files
        shouldBeDeleted += randomlyAddNonUsedDataFiles(dataPath);

        // manifests
        addNonUsedFiles(
                manifestDir,
                fileNum,
                Arrays.asList("manifest-list-", "manifest-", "index-manifest-", "UNKNOWN-"));
        shouldBeDeleted += fileNum;

        // branch snapshot
        addNonUsedFiles(
                new Path(branchPath(tablePath, "branch1") + "/snapshot"),
                fileNum,
                Collections.singletonList("UNKNOWN"));
        shouldBeDeleted += fileNum;

        return shouldBeDeleted;
    }

    private List<TestPojo> generateData() {
        int num = RANDOM.nextInt(6) + 5;
        List<TestPojo> data = new ArrayList<>(num);
        for (int i = 0; i < num; i++) {
            data.add(TestPojo.next());
        }
        return data;
    }

    private void commit(List<TestPojo> data) throws Exception {
        for (TestPojo d : data) {
            write.write(d.toRow(RowKind.INSERT));
        }
        commit.commit(incrementalIdentifier, write.prepareCommit(true, incrementalIdentifier));
        incrementalIdentifier++;
    }

    private List<TestPojo> commitUpdate(List<TestPojo> updates) throws Exception {
        List<TestPojo> after = new ArrayList<>();
        for (TestPojo u : updates) {
            write.write(u.toRow(RowKind.UPDATE_BEFORE));
            TestPojo updateAfter = u.copyWithNewValue();
            after.add(updateAfter);
            write.write(updateAfter.toRow(RowKind.UPDATE_AFTER));
        }
        commit.commit(incrementalIdentifier, write.prepareCommit(true, incrementalIdentifier));
        incrementalIdentifier++;
        return after;
    }

    private void recordSnapshotData(
            List<TestPojo> data,
            Map<Long, List<TestPojo>> snapshotData,
            SnapshotManager snapshotManager) {
        Snapshot latest = snapshotManager.latestSnapshot();
        if (latest.commitKind() == Snapshot.CommitKind.COMPACT) {
            snapshotData.put(latest.id() - 1, data);
        }
        snapshotData.put(latest.id(), data);
    }

    private void recordChangelogData(
            List<TestPojo> updateBefore,
            List<TestPojo> updateAfter,
            Map<Long, List<InternalRow>> changelogData,
            SnapshotManager snapshotManager) {
        Snapshot latest = snapshotManager.latestSnapshot();
        boolean isInsert = updateBefore.isEmpty();
        if (table.coreOptions().changelogProducer() == CoreOptions.ChangelogProducer.INPUT) {
            List<InternalRow> data = new ArrayList<>();
            for (TestPojo testPojo : updateBefore) {
                data.add(testPojo.toRow(RowKind.UPDATE_BEFORE));
            }
            for (TestPojo testPojo : updateAfter) {
                data.add(testPojo.toRow(isInsert ? RowKind.INSERT : RowKind.UPDATE_AFTER));
            }
            if (latest.commitKind() != Snapshot.CommitKind.COMPACT) {
                changelogData.put(latest.id(), data);
            } else {
                changelogData.put(latest.id() - 1, data);
                changelogData.put(latest.id(), new ArrayList<>());
            }
        } else {
            changelogData.put(latest.id(), new ArrayList<>());
        }
    }

    private int randomlyAddNonUsedDataFiles(Path dataPath) throws IOException {
        int addedFiles = 0;
        List<Path> part1 = listSubDirs(dataPath, p -> p.getName().contains("="));
        List<Path> part2 = new ArrayList<>();
        List<Path> buckets = new ArrayList<>();
        for (Path path : part1) {
            part2.addAll(listSubDirs(path, p -> p.getName().contains("=")));
        }
        for (Path path : part2) {
            buckets.addAll(listSubDirs(path, p -> p.getName().startsWith(BUCKET_PATH_PREFIX)));
        }

        // add files
        List<Path> corruptedBuckets = randomlyPick(buckets);
        for (Path path : corruptedBuckets) {
            addNonUsedFiles(
                    path,
                    1,
                    Arrays.asList(
                            table.coreOptions().dataFilePrefix(),
                            table.coreOptions().changelogFilePrefix(),
                            "UNKNOWN-"));
        }
        addedFiles += corruptedBuckets.size();

        return addedFiles;
    }

    private <T> List<T> randomlyPick(List<T> list) {
        int num = RANDOM.nextInt(list.size());
        num = num == 0 ? 1 : num;
        List<T> copy = new ArrayList<>(list);
        List<T> picked = new ArrayList<>();
        for (int i = 0; i < num; i++) {
            int index = RANDOM.nextInt(copy.size());
            picked.add(copy.remove(index));
        }
        return picked;
    }

    private void addNonUsedFiles(Path dir, int fileNum, List<String> fileNamePrefix)
            throws IOException {
        for (int i = 0; i < fileNum; i++) {
            String fileName =
                    fileNamePrefix.get(RANDOM.nextInt(fileNamePrefix.size())) + UUID.randomUUID();
            Path file = new Path(dir, fileName);
            fileIO.tryToWriteAtomic(file, "");
            manuallyAddedFiles.add(file);
        }
    }

    private List<Path> listSubDirs(Path root, Predicate<Path> filter) throws IOException {
        return Arrays.stream(fileIO.listStatus(root))
                .map(FileStatus::getPath)
                .filter(filter)
                .collect(Collectors.toList());
    }

    private static class TestPojo {

        private static int increaseKey = 0;

        private final int pk;
        // 0-2
        private final int part1;
        // A-C
        private final String part2;
        private final String value;

        public TestPojo(int pk, int part1, String part2, String value) {
            this.pk = pk;
            this.part1 = part1;
            this.part2 = part2;
            this.value = value;
        }

        public InternalRow toRow(RowKind rowKind) {
            return GenericRow.ofKind(
                    rowKind,
                    pk,
                    part1,
                    BinaryString.fromString(part2),
                    BinaryString.fromString(value));
        }

        public String toInsertValueString() {
            return String.format("(%d, %d, '%s', '%s')", pk, part1, part2, value);
        }

        public TestPojo copyWithNewValue() {
            return new TestPojo(pk, part1, part2, randomValue());
        }

        @Override
        public String toString() {
            return "TestPojo{"
                    + "pk="
                    + pk
                    + ", part1="
                    + part1
                    + ", part2='"
                    + part2
                    + '\''
                    + ", value='"
                    + value
                    + '\''
                    + '}';
        }

        public static void reset() {
            increaseKey = 0;
        }

        public static TestPojo next() {
            int pk = increaseKey++;
            int part1 = RANDOM.nextInt(3);
            char c = (char) (RANDOM.nextInt(3) + 'A');
            String part2 = String.valueOf(c);
            String value = randomValue();
            return new TestPojo(pk, part1, part2, value);
        }

        public static List<String> formatData(List<TestPojo> data) {
            return data.stream().map(TestPojo::format).collect(Collectors.toList());
        }

        private String format() {
            return String.format("%d, %d, %s, %s", pk, part1, part2, value);
        }
    }

    private static String randomValue() {
        return StringUtils.getRandomString(RANDOM, 5, 20, 'a', 'z');
    }

    private FileStoreTable createFileStoreTable(RowType rowType, Options conf) throws Exception {
        conf.set(CoreOptions.PATH, tablePath.toString());
        conf.set(CoreOptions.BUCKET, RANDOM.nextInt(3) + 1);
        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(fileIO, tablePath),
                        new Schema(
                                rowType.getFields(),
                                Arrays.asList("part1", "part2"),
                                Arrays.asList("pk", "part1", "part2"),
                                conf.toMap(),
                                ""));
        return FileStoreTableFactory.create(fileIO, tablePath, tableSchema);
    }
}
