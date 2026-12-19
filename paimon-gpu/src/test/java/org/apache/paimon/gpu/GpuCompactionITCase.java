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

package org.apache.paimon.gpu;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Compacts two copies of one table, one with Paimon's rewriter and one through {@link
 * GpuCompactRewriterFactory}, and requires the same rows and the same data-file metadata after
 * every step. The device cases run only in a TornadoVM JVM with the cuDF Parquet tasks (see the
 * module's pom) and are skipped otherwise; the CPU cases write and compact real Parquet files on
 * every host, so the module's Hadoop and Parquet test classpath is always exercised.
 */
public class GpuCompactionITCase {

    private static final int KEYS = 200_000;
    private static final int BUCKETS = 2;

    @TempDir java.nio.file.Path tempDir;

    private long commitId;

    private static void assumeDevice() {
        boolean available;
        try {
            // A TornadoVM JVM: its runtime module is on the boot layer (TornadoVM 8.3.0's argument
            // file no longer sets the tornado.load.* properties that 8.2.0's did).
            boolean tornadoJvm =
                    ModuleLayer.boot().findModule("tornado.runtime").isPresent()
                            || System.getProperty("tornado.load.runtime.implementation") != null;
            available =
                    tornadoJvm
                            && uk.ac.manchester.tornado.cudf.Cudf.isParquetAvailable()
                            && uk.ac.manchester.tornado.cudf.Cudf.isWriterAvailable();
        } catch (Throwable e) {
            available = false;
        }
        assumeTrue(available, "no TornadoVM device with the cuDF Parquet tasks");
    }

    /**
     * Closing the factory before the first bucket opens is terminal: Paimon's rewriter compacts
     * every bucket and no device plan is allocated. Needs no device.
     */
    @Test
    public void testClosedFactoryCompactsOnTheCpu() throws Exception {
        java.nio.file.Path cpuDir = tempDir.resolve("cpu");
        java.nio.file.Path gpuDir = tempDir.resolve("gpu");
        FileStoreTable cpu = createTable(cpuDir);
        SplittableRandom random = new SplittableRandom(7);
        write(cpu, true, random, 1.0, 0);
        write(cpu, false, random, 0.3, 1);
        copy(cpuDir, gpuDir);
        FileStoreTable gpu = load(gpuDir);

        GpuCompactRewriterFactory factory = new GpuCompactRewriterFactory(gpu);
        factory.close();
        compact(cpu, null, true);
        compact(gpu, factory, true);
        assertSame(cpu, gpu);
        assertThat(factory.stats())
                .startsWith("device batches=0 ")
                .contains("cpu compactions=" + BUCKETS + " [factory closed, factory closed]");
    }

    /**
     * A table the device does not handle (here a sequence field) is compacted by Paimon's rewriter
     * through the factory, with real Parquet files. Needs no device.
     */
    @Test
    public void testUnsupportedTableCompactsOnTheCpu() throws Exception {
        java.nio.file.Path cpuDir = tempDir.resolve("cpu");
        java.nio.file.Path gpuDir = tempDir.resolve("gpu");
        FileStoreTable cpu = createTable(cpuDir, Collections.singletonMap("sequence.field", "ts"));
        SplittableRandom random = new SplittableRandom(11);
        write(cpu, true, random, 1.0, 0);
        write(cpu, false, random, 0.3, 1);
        copy(cpuDir, gpuDir);
        FileStoreTable gpu = load(gpuDir);

        try (GpuCompactRewriterFactory factory = new GpuCompactRewriterFactory(gpu)) {
            compact(cpu, null, true);
            compact(gpu, factory, true);
            assertSame(cpu, gpu);
            assertThat(factory.stats()).startsWith("device batches=0 ").contains("sequence.field");
        }
    }

    /**
     * The factory is built on the table, but the compacting write runs on {@code
     * table.copy(ignore-delete=true)}: the writer's options decide, and the device does not take a
     * compaction whose retractions the writer ignores. Paimon keeps key 7; so must the factory.
     * Needs no device.
     */
    @Test
    public void testIgnoreDeleteOnTheWriterCompactsOnTheCpu() throws Exception {
        assertWriterOverrideCompactsOnTheCpu(
                Collections.singletonMap("ignore-delete", "true"), "ignore-delete");
    }

    /**
     * A {@code file.format=orc} override on the compacting write: the device writes Parquet only,
     * so the factory leaves the compaction to Paimon, which writes ORC. Needs no device.
     */
    @Test
    public void testOrcOnTheWriterCompactsOnTheCpu() throws Exception {
        assertWriterOverrideCompactsOnTheCpu(
                Collections.singletonMap("file.format", "orc"), "a file format other than parquet");
    }

    private void assertWriterOverrideCompactsOnTheCpu(Map<String, String> override, String reason)
            throws Exception {
        java.nio.file.Path cpuDir = tempDir.resolve("cpu");
        java.nio.file.Path gpuDir = tempDir.resolve("gpu");
        FileStoreTable cpu = createTable(cpuDir);
        writeRow(cpu, GenericRow.of(7L, 1, 1.0, 0L, 0, BinaryString.fromString("a")));
        writeRow(cpu, GenericRow.ofKind(RowKind.DELETE, 7L, 1, 1.0, 0L, 0, null));
        copy(cpuDir, gpuDir);
        FileStoreTable gpu = load(gpuDir);

        try (GpuCompactRewriterFactory factory = new GpuCompactRewriterFactory(gpu)) {
            compact(cpu, null, true, override);
            compact(gpu, factory, true, override);
            assertSame(cpu, gpu);
            assertThat(factory.stats()).startsWith("device batches=0 ").contains(reason);
        }
    }

    /** Writes one row and commits it. */
    private void writeRow(FileStoreTable table, InternalRow row) throws Exception {
        try (TableWriteImpl<?> write = table.newWrite("test")) {
            write.write(row);
            commit(table, write);
        }
    }

    @Test
    public void testDeviceCompactionsMatchPaimons() throws Exception {
        assumeDevice();
        java.nio.file.Path cpuDir = tempDir.resolve("cpu");
        java.nio.file.Path gpuDir = tempDir.resolve("gpu");
        FileStoreTable cpu = createTable(cpuDir);
        SplittableRandom random = new SplittableRandom(42);
        write(cpu, true, random, 1.0, 0);
        for (int round = 1; round <= 2; round++) {
            write(cpu, false, random, 0.3, round);
        }
        copy(cpuDir, gpuDir);
        FileStoreTable gpu = load(gpuDir);

        try (GpuCompactRewriterFactory factory = new GpuCompactRewriterFactory(gpu)) {
            compact(cpu, null, true);
            compact(gpu, factory, true);
            assertSame(cpu, gpu);

            // Trigger 2 makes Paimon write level-1 outputs too, which keep retractions; the inputs
            // now mix files Paimon wrote with files the device wrote.
            for (int step = 0; step < 3; step++) {
                write(cpu, false, new SplittableRandom(100 + step), 0.3, 10 + step);
                write(gpu, false, new SplittableRandom(100 + step), 0.3, 10 + step);
                compactPartial(cpu, null);
                compactPartial(gpu, factory);
                assertSame(cpu, gpu);
            }

            compact(cpu, null, true);
            compact(gpu, factory, true);
            assertSame(cpu, gpu);
            assertThat(factory.stats())
                    .doesNotContain("device batches=0")
                    .contains("cpu compactions=0");
        }
    }

    /**
     * Two writers opened on the same empty bucket before either commits both write sequence number
     * 0. Paimon's merge readers then order an equal sequence number's retraction before its
     * addition, so the addition survives whichever file comes first.
     */
    @Test
    public void testEqualSequenceNumbersKeepTheInsertBeforeADelete() throws Exception {
        assumeDevice();
        assertEqualSequenceNumbersKeepTheAddition(RowKind.INSERT, RowKind.DELETE);
    }

    @Test
    public void testEqualSequenceNumbersKeepTheInsertAfterADelete() throws Exception {
        assumeDevice();
        assertEqualSequenceNumbersKeepTheAddition(RowKind.DELETE, RowKind.INSERT);
    }

    @Test
    public void testEqualSequenceNumbersKeepTheUpdateAfter() throws Exception {
        assumeDevice();
        assertEqualSequenceNumbersKeepTheAddition(RowKind.UPDATE_BEFORE, RowKind.UPDATE_AFTER);
    }

    private void assertEqualSequenceNumbersKeepTheAddition(RowKind first, RowKind second)
            throws Exception {
        java.nio.file.Path cpuDir = tempDir.resolve("cpu");
        java.nio.file.Path gpuDir = tempDir.resolve("gpu");
        FileStoreTable cpu = createTable(cpuDir, Collections.emptyMap());
        writeConcurrently(
                cpu,
                GenericRow.ofKind(first, 1L, 10, 1.0, 0L, 1, BinaryString.fromString("a")),
                GenericRow.ofKind(second, 1L, 10, 1.0, 0L, 1, BinaryString.fromString("a")));
        copy(cpuDir, gpuDir);
        FileStoreTable gpu = load(gpuDir);

        try (GpuCompactRewriterFactory factory = new GpuCompactRewriterFactory(gpu)) {
            compact(cpu, null, true);
            compact(gpu, factory, true);
            assertThat(rows(load(cpuDir))).containsExactly("1|10|1.0|0|1|a");
            assertSame(cpu, gpu);
            assertThat(factory.stats())
                    .doesNotContain("device batches=0")
                    .contains("cpu compactions=0");
        }
    }

    /**
     * Two additions of one key with the same sequence number: which one Paimon keeps depends on its
     * readers' order, so the device hands the compaction to Paimon's rewriter.
     */
    @Test
    public void testEqualSequenceNumbersAndKindsRunOnTheCpu() throws Exception {
        assumeDevice();
        java.nio.file.Path cpuDir = tempDir.resolve("cpu");
        java.nio.file.Path gpuDir = tempDir.resolve("gpu");
        FileStoreTable cpu = createTable(cpuDir, Collections.emptyMap());
        writeConcurrently(
                cpu,
                GenericRow.of(1L, 10, 1.0, 0L, 1, BinaryString.fromString("a")),
                GenericRow.of(1L, 20, 2.0, 0L, 2, BinaryString.fromString("b")));
        copy(cpuDir, gpuDir);
        FileStoreTable gpu = load(gpuDir);

        try (GpuCompactRewriterFactory factory = new GpuCompactRewriterFactory(gpu)) {
            compact(cpu, null, true);
            compact(gpu, factory, true);
            assertSame(cpu, gpu);
            assertThat(factory.stats()).contains("cpu compactions=1").contains("equal");
        }
    }

    /**
     * With {@code sequence.snapshot-ordering}, Paimon's readers order rows by the snapshot that
     * committed their file, not by the sequence numbers in the file; the device does not take such
     * tables. Writer A's row has sequence number 2 and commits first; writer B's has 0 and commits
     * second, so B's value wins.
     */
    @Test
    public void testSnapshotSequenceOrderingRunsOnTheCpu() throws Exception {
        assumeDevice();
        java.nio.file.Path cpuDir = tempDir.resolve("cpu");
        java.nio.file.Path gpuDir = tempDir.resolve("gpu");
        FileStoreTable cpu =
                createTable(cpuDir, Collections.singletonMap("sequence.snapshot-ordering", "true"));
        try (TableWriteImpl<?> a = cpu.newWrite("a");
                TableWriteImpl<?> b = cpu.newWrite("b")) {
            for (int i = 0; i < 3; i++) {
                a.write(GenericRow.of(1L, 10, 1.0, 0L, 1, BinaryString.fromString("a")));
            }
            b.write(GenericRow.of(1L, 20, 2.0, 0L, 2, BinaryString.fromString("b")));
            commit(cpu, a);
            commit(cpu, b);
        }
        copy(cpuDir, gpuDir);
        FileStoreTable gpu = load(gpuDir);

        try (GpuCompactRewriterFactory factory = new GpuCompactRewriterFactory(gpu)) {
            compact(cpu, null, true);
            compact(gpu, factory, true);
            assertThat(rows(load(cpuDir))).containsExactly("1|20|2.0|0|2|b");
            assertSame(cpu, gpu);
            assertThat(factory.stats()).contains("device batches=0");
        }
    }

    /** Writes each row from its own writer, both opened before either commits. */
    private void writeConcurrently(FileStoreTable table, InternalRow first, InternalRow second)
            throws Exception {
        try (TableWriteImpl<?> a = table.newWrite("a");
                TableWriteImpl<?> b = table.newWrite("b")) {
            a.write(first);
            b.write(second);
            commit(table, a);
            commit(table, b);
        }
    }

    private void commit(FileStoreTable table, TableWriteImpl<?> write) throws Exception {
        long id = ++commitId;
        try (TableCommitImpl commit = table.newCommit("test")) {
            commit.commit(id, write.prepareCommit(true, id));
        }
    }

    private FileStoreTable createTable(java.nio.file.Path dir) throws Exception {
        return createTable(dir, Collections.emptyMap());
    }

    private FileStoreTable createTable(java.nio.file.Path dir, Map<String, String> extra)
            throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("bucket", Integer.toString(BUCKETS));
        options.put("file.format", "parquet");
        options.put("file.compression", "zstd");
        options.put("write-only", "true");
        options.putAll(extra);
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.BIGINT().notNull(),
                            DataTypes.INT(),
                            DataTypes.DOUBLE(),
                            DataTypes.BIGINT(),
                            DataTypes.INT(),
                            DataTypes.STRING()
                        },
                        new String[] {"k", "qty", "price", "ts", "flag", "comment"});
        Path path = new Path(dir.toUri());
        TableSchema schema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(LocalFileIO.create(), path),
                        new Schema(
                                rowType.getFields(),
                                Collections.emptyList(),
                                Collections.singletonList("k"),
                                options,
                                ""));
        return FileStoreTableFactory.create(LocalFileIO.create(), path, schema);
    }

    private static FileStoreTable load(java.nio.file.Path dir) {
        return FileStoreTableFactory.create(LocalFileIO.create(), new Path(dir.toUri()));
    }

    private void write(
            FileStoreTable table, boolean base, SplittableRandom random, double share, int round)
            throws Exception {
        long id = ++commitId;
        try (TableWriteImpl<?> write = table.newWrite("test");
                TableCommitImpl commit = table.newCommit("test")) {
            for (long i = 0; i < KEYS; i++) {
                if (!base && random.nextDouble() >= share) {
                    continue;
                }
                long key = base ? i : random.nextLong(KEYS);
                if (!base && random.nextDouble() < 0.02) {
                    write.write(GenericRow.ofKind(RowKind.DELETE, key, 0, 0.0, 0L, 0, null));
                    continue;
                }
                write.write(
                        GenericRow.of(
                                key,
                                random.nextInt(20) == 0 ? null : random.nextInt(1, 51),
                                Math.round(random.nextDouble(1, 100000) * 100) / 100.0,
                                1_700_000_000_000L + random.nextLong(1_000_000_000L),
                                round,
                                random.nextInt(10) == 0
                                        ? null
                                        : BinaryString.fromString(
                                                "c"
                                                        + round
                                                        + " "
                                                        + Long.toHexString(random.nextLong()))));
            }
            commit.commit(id, write.prepareCommit(true, id));
        }
    }

    private void compact(FileStoreTable table, GpuCompactRewriterFactory factory, boolean full)
            throws Exception {
        compact(table, factory, full, Collections.emptyMap());
    }

    /** Compacts every bucket through a write on {@code table.copy(dynamic)}, as an engine would. */
    private void compact(
            FileStoreTable table,
            GpuCompactRewriterFactory factory,
            boolean full,
            Map<String, String> extra)
            throws Exception {
        Map<String, String> dynamic = new HashMap<>(extra);
        dynamic.put("write-only", "false");
        if (!full) {
            dynamic.put("num-sorted-run.compaction-trigger", "2");
        }
        FileStoreTable compacting = table.copy(dynamic);
        long id = ++commitId;
        try (IOManagerImpl io = new IOManagerImpl(tempDir.toString());
                TableWriteImpl<?> write = compacting.newWrite("test");
                TableCommitImpl commit = compacting.newCommit("test")) {
            write.withIOManager(io);
            if (factory != null) {
                write.withCompactRewriterFactory(factory);
            }
            for (int bucket = 0; bucket < BUCKETS; bucket++) {
                write.compact(BinaryRow.EMPTY_ROW, bucket, full);
            }
            commit.commit(id, write.prepareCommit(true, id));
        }
    }

    private void compactPartial(FileStoreTable table, GpuCompactRewriterFactory factory)
            throws Exception {
        compact(table, factory, false);
    }

    private static void assertSame(FileStoreTable cpu, FileStoreTable gpu) throws Exception {
        assertThat(rows(load(path(gpu)))).isEqualTo(rows(load(path(cpu))));
        assertThat(files(load(path(gpu)))).isEqualTo(files(load(path(cpu))));
    }

    private static java.nio.file.Path path(FileStoreTable table) {
        return java.nio.file.Paths.get(table.location().toUri());
    }

    private static List<String> rows(FileStoreTable table) throws Exception {
        ReadBuilder rb = table.newReadBuilder();
        List<String> rows = new ArrayList<>();
        try (RecordReaderIterator<InternalRow> it =
                new RecordReaderIterator<>(rb.newRead().createReader(rb.newScan().plan()))) {
            while (it.hasNext()) {
                InternalRow r = it.next();
                rows.add(
                        r.getLong(0)
                                + "|"
                                + (r.isNullAt(1) ? null : r.getInt(1))
                                + "|"
                                + r.getDouble(2)
                                + "|"
                                + r.getLong(3)
                                + "|"
                                + r.getInt(4)
                                + "|"
                                + (r.isNullAt(5) ? null : r.getString(5)));
            }
        }
        Collections.sort(rows);
        return rows;
    }

    /** The latest snapshot's data files without names, sizes or times, bucket by bucket. */
    private static List<String> files(FileStoreTable table) {
        List<String> files = new ArrayList<>();
        for (DataSplit split : table.newSnapshotReader().read().dataSplits()) {
            for (DataFileMeta f : split.dataFiles()) {
                files.add(
                        String.format(
                                "bucket=%d level=%d rows=%d key=[%d,%d] seq=[%d,%d] deletes=%s"
                                        + " keyStats=%s valueStats=%s cols=%s",
                                split.bucket(),
                                f.level(),
                                f.rowCount(),
                                f.minKey().getLong(0),
                                f.maxKey().getLong(0),
                                f.minSequenceNumber(),
                                f.maxSequenceNumber(),
                                f.deleteRowCount().orElse(-1L),
                                stats(f.keyStats(), RowType.of(DataTypes.BIGINT())),
                                stats(f.valueStats(), table.rowType()),
                                f.valueStatsCols()));
            }
        }
        Collections.sort(files);
        return files;
    }

    /**
     * Stats as values. A zero bound prints without its sign: libcudf writes a zero minimum as -0.0,
     * as the Parquet format recommends, where parquet-mr writes 0.0, and both bound the same
     * values.
     */
    private static String stats(SimpleStats stats, RowType type) {
        StringBuilder b = new StringBuilder();
        for (int i = 0; i < stats.minValues().getFieldCount(); i++) {
            InternalRow.FieldGetter getter = InternalRow.createFieldGetter(type.getTypeAt(i), i);
            b.append(zero(getter.getFieldOrNull(stats.minValues())))
                    .append("..")
                    .append(zero(getter.getFieldOrNull(stats.maxValues())))
                    .append(" nulls=")
                    .append(stats.nullCounts().getLong(i))
                    .append("; ");
        }
        return b.toString();
    }

    private static Object zero(Object value) {
        if (value instanceof Double && (Double) value == 0.0) {
            return 0.0;
        }
        return value;
    }

    private static void copy(java.nio.file.Path from, java.nio.file.Path to) throws IOException {
        try (Stream<java.nio.file.Path> paths = Files.walk(from)) {
            for (java.nio.file.Path source : (Iterable<java.nio.file.Path>) paths::iterator) {
                Files.copy(
                        source,
                        to.resolve(from.relativize(source).toString()),
                        StandardCopyOption.COPY_ATTRIBUTES);
            }
        }
    }
}
