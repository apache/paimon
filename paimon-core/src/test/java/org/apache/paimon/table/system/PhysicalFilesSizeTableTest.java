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

package org.apache.paimon.table.system;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.table.ExpireSnapshotsImpl;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.apache.paimon.catalog.Identifier.SYSTEM_BRANCH_PREFIX;
import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit tests for {@link PhysicalFilesSizeTable}. */
public class PhysicalFilesSizeTableTest extends TableTestBase {

    private static final String SYSTEM_TABLE =
            SYSTEM_TABLE_SPLITTER + PhysicalFilesSizeTable.PHYSICAL_FILES_SIZE;

    private static final int MANIFEST_COUNT = 0;
    private static final int MANIFEST_SIZE = 1;
    private static final int DATA_COUNT = 2;
    private static final int DATA_SIZE = 3;
    private static final int INDEX_COUNT = 4;
    private static final int INDEX_SIZE = 5;

    @Test
    public void testEmptyTableHasNoFiles() throws Exception {
        catalog.createTable(identifier(), schemaDefault(), false);
        assertThat(sizes(DEFAULT_TABLE_NAME)).containsExactly(0L, 0L, 0L, 0L, 0L, 0L);
    }

    @Test
    public void testSingleRowWithDocumentedColumns() throws Exception {
        catalog.createTable(identifier(), schemaDefault(), false);
        Table table = catalog.getTable(identifier(DEFAULT_TABLE_NAME + SYSTEM_TABLE));
        assertThat(table.rowType().getFieldNames())
                .containsExactly(
                        "manifest_file_count",
                        "manifest_file_size",
                        "data_file_count",
                        "data_file_size",
                        "index_file_count",
                        "index_file_size");
        assertThat(table.primaryKeys()).isEmpty();
        assertThat(table.name()).isEqualTo(DEFAULT_TABLE_NAME + SYSTEM_TABLE);
    }

    @Test
    public void testWrittenFilesAreCounted() throws Exception {
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema());
        write(table, GenericRow.of(1));
        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[MANIFEST_COUNT]).isGreaterThan(0L);
        assertThat(sizes[MANIFEST_SIZE]).isGreaterThan(0L);
        long[] bucket = physical(table, bucketPath(table));
        assertThat(sizes[DATA_COUNT]).isEqualTo(bucket[0]);
        assertThat(sizes[DATA_SIZE]).isEqualTo(bucket[1]);
        assertThat(sizes[INDEX_COUNT]).isZero();
    }

    @Test
    public void testProjectionAndFilter() throws Exception {
        createTable(DEFAULT_TABLE_NAME, schema());
        Table table = catalog.getTable(identifier(DEFAULT_TABLE_NAME + SYSTEM_TABLE));

        ReadBuilder readBuilder = table.newReadBuilder();
        readBuilder.withProjection(new int[] {DATA_COUNT, DATA_SIZE});
        List<InternalRow> projected = readRows(readBuilder);
        assertThat(projected).hasSize(1);
        assertThat(projected.get(0).getLong(0)).isZero();
        assertThat(projected.get(0).getLong(1)).isZero();

        PredicateBuilder predicateBuilder = new PredicateBuilder(table.rowType());
        readBuilder = table.newReadBuilder();
        readBuilder.withFilter(predicateBuilder.equal(DATA_COUNT, 0L));
        assertThat(readRows(readBuilder)).hasSize(1);

        readBuilder = table.newReadBuilder();
        readBuilder.withFilter(predicateBuilder.equal(DATA_COUNT, 5L));
        assertThat(readRows(readBuilder)).isEmpty();
    }

    @Test
    public void testEveryFileInABucketIsDataOrIndex() throws Exception {
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema());
        write(table, GenericRow.of(1));
        long[] base = sizes(DEFAULT_TABLE_NAME);

        String dataName = "data-00000000-0000-0000-0000-000000000001-0.parquet";
        // Whatever the name, a regular file under a bucket occupies storage as data: sidecars,
        // hidden files, files in nested directories, in-flight temporary files and unrecognized
        // names all count.
        List<String> dataFiles =
                Arrays.asList(
                        dataName,
                        "changelog-00000000-0000-0000-0000-000000000002-0.parquet",
                        dataName + ".index",
                        dataName + ".blobref",
                        dataName + ".row",
                        dataName + ".crc",
                        "_SUCCESS",
                        ".hidden-orphan-file",
                        "unrecognized-orphan-file",
                        "archive.tmp",
                        "1001/0010/1010/11110000/" + dataName,
                        "1001/0010/1010/11110000/changelog-orphan.parquet",
                        ".staging/" + dataName,
                        new Path(bucketPath(table), dataName).createTempPath().getName(),
                        "tmp-compacted-changelog-00000000-0000-0000-0000-000000000015");
        for (String name : dataFiles) {
            writeBytes(table, new Path(bucketPath(table), name), 7);
        }
        // Only an index file sitting directly in the bucket directory is an index file.
        writeBytes(
                table,
                new Path(bucketPath(table), "index-00000000-0000-0000-0000-000000000003-0"),
                19);
        writeBytes(
                table,
                new Path(bucketPath(table), "nested/index-00000000-0000-0000-0000-000000000004-0"),
                23);
        // A directory named like a bucket below the bucket is not a bucket of the table, so a file
        // in it is data as well.
        writeBytes(table, new Path(bucketPath(table), ".staging/bucket-2/index-test"), 29);

        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[DATA_COUNT]).isEqualTo(base[DATA_COUNT] + dataFiles.size() + 2L);
        assertThat(sizes[DATA_SIZE]).isEqualTo(base[DATA_SIZE] + 7L * dataFiles.size() + 52L);
        assertThat(sizes[INDEX_COUNT]).isEqualTo(base[INDEX_COUNT] + 1L);
        assertThat(sizes[INDEX_SIZE]).isEqualTo(base[INDEX_SIZE] + 19L);
    }

    @Test
    public void testRegularFilesNamedLikeMetadataDirectoriesAreIgnored() throws Exception {
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema());
        // A regular file at the table root is not a directory of the table, even when it is named
        // like one, so it holds no manifest, statistics or index file.
        writeBytes(table, new Path(table.location(), "manifest"), 7);
        writeBytes(table, new Path(table.location(), "statistics"), 11);
        writeBytes(table, new Path(table.location(), "index"), 13);

        assertThat(sizes(DEFAULT_TABLE_NAME)).containsExactly(0L, 0L, 0L, 0L, 0L, 0L);
    }

    @Test
    public void testRelativeWarehousePath() throws Exception {
        // A file system may answer a relative request with an absolute path, so the paths of a
        // listing and the paths of the table must be compared in the form the file system uses.
        Path warehouse = new Path("target/physical-files-size-relative-" + UUID.randomUUID());
        FileIO fileIO = LocalFileIO.create();
        try {
            Catalog relativeCatalog = new FileSystemCatalog(fileIO, warehouse);
            relativeCatalog.createDatabase("sizedb", true);

            Identifier identifier = Identifier.create("sizedb", "t");
            relativeCatalog.createTable(identifier, schema().build(), false);
            write((FileStoreTable) relativeCatalog.getTable(identifier), GenericRow.of(1));

            long[] sizes = readRow(relativeCatalog.getTable(systemTable("sizedb", "t")));
            assertThat(sizes[MANIFEST_COUNT]).isGreaterThan(0L);
            assertThat(sizes[DATA_COUNT]).isGreaterThan(0L);

            // A data root below a directory named like a bucket is still recognized, so a file in
            // the path directory that sits in no bucket stays out of the result.
            Identifier nested = Identifier.create("sizedb", "nested");
            relativeCatalog.createTable(
                    nested,
                    schemaWith("data-file.path-directory", "bucket-5/payload").build(),
                    false);
            FileStoreTable nestedTable = (FileStoreTable) relativeCatalog.getTable(nested);
            writeBytes(
                    nestedTable, new Path(nestedTable.location(), "bucket-5/payload/residue"), 7);
            writeBytes(
                    nestedTable,
                    new Path(nestedTable.location(), "bucket-5/payload/bucket-0/data.parquet"),
                    7);

            long[] nestedSizes = readRow(relativeCatalog.getTable(systemTable("sizedb", "nested")));
            assertThat(nestedSizes[DATA_COUNT]).isEqualTo(1L);
            assertThat(nestedSizes[DATA_SIZE]).isEqualTo(7L);
        } finally {
            fileIO.delete(warehouse, true);
        }
    }

    private static Identifier systemTable(String database, String tableName) {
        return Identifier.create(database, tableName + SYSTEM_TABLE);
    }

    @Test
    public void testManifestDirectory() throws Exception {
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema());
        write(table, GenericRow.of(1));
        long[] base = sizes(DEFAULT_TABLE_NAME);
        assertThat(base[MANIFEST_COUNT]).isGreaterThan(0L);

        Path manifest = new Path(table.location(), "manifest");
        writeBytes(table, new Path(manifest, "manifest-extra"), 11);
        writeBytes(table, new Path(manifest, "manifest-list-extra"), 13);
        writeBytes(table, new Path(manifest, "index-manifest-extra"), 17);
        // Anything else under manifest/, at any depth, is not a manifest file.
        writeBytes(table, new Path(manifest, "tmp-extra"), 19);
        writeBytes(table, new Path(manifest, "nested/manifest-nested"), 23);

        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[MANIFEST_COUNT]).isEqualTo(base[MANIFEST_COUNT] + 3L);
        assertThat(sizes[MANIFEST_SIZE]).isEqualTo(base[MANIFEST_SIZE] + 41L);
        assertThat(sizes[DATA_COUNT]).isEqualTo(base[DATA_COUNT]);
        assertThat(sizes[INDEX_COUNT]).isEqualTo(base[INDEX_COUNT]);
    }

    @Test
    public void testStatisticsAndIndexDirectories() throws Exception {
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema());
        long[] base = sizes(DEFAULT_TABLE_NAME);

        writeBytes(table, new Path(table.location(), "statistics/stat-extra"), 11);
        writeBytes(table, new Path(table.location(), "statistics/other"), 13);
        writeBytes(table, new Path(table.location(), "index/index-extra"), 17);
        writeBytes(table, new Path(table.location(), "index/other"), 19);
        // The directories are listed without recursion.
        writeBytes(table, new Path(table.location(), "index/nested/deep"), 23);

        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[MANIFEST_COUNT]).isEqualTo(base[MANIFEST_COUNT] + 2L);
        assertThat(sizes[MANIFEST_SIZE]).isEqualTo(base[MANIFEST_SIZE] + 24L);
        assertThat(sizes[INDEX_COUNT]).isEqualTo(base[INDEX_COUNT] + 2L);
        assertThat(sizes[INDEX_SIZE]).isEqualTo(base[INDEX_SIZE] + 36L);
        assertThat(sizes[DATA_COUNT]).isEqualTo(base[DATA_COUNT]);
    }

    @Test
    public void testPostponeBucket() throws Exception {
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema());
        writeBytes(table, new Path(table.location(), "bucket-postpone/index-extra"), 19);
        writeBytes(table, new Path(table.location(), "bucket-postpone/data.parquet"), 7);

        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[INDEX_COUNT]).isEqualTo(1L);
        assertThat(sizes[INDEX_SIZE]).isEqualTo(19L);
        assertThat(sizes[DATA_COUNT]).isEqualTo(1L);
        assertThat(sizes[DATA_SIZE]).isEqualTo(7L);
    }

    @Test
    public void testNegativeBucketDirectoryIsNotABucket() throws Exception {
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema());
        // A bucket is never negative: unaware bucket mode writes bucket-0 and the postpone bucket
        // is written as "bucket-postpone", so a negative name is not a bucket of this table.
        writeBytes(table, new Path(table.location(), "bucket--2/data.parquet"), 7);
        writeBytes(table, new Path(table.location(), "bucket--2/index-extra"), 11);
        // A name with leading zeros and a name beyond the int range are still bucket names.
        writeBytes(table, new Path(table.location(), "bucket-00/data.parquet"), 13);
        writeBytes(
                table, new Path(table.location(), "bucket-99999999999999999999/data.parquet"), 17);

        assertThat(sizes(DEFAULT_TABLE_NAME)).containsExactly(0L, 0L, 2L, 30L, 0L, 0L);
    }

    @Test
    public void testIndexFilesUnderABucketNamedPathDirectory() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("id")
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR.key(), "true")
                        .option(CoreOptions.DATA_FILE_PATH_DIRECTORY.key(), "bucket-5/payload")
                        .build();
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema);
        // Dynamic bucket mode needs an explicit bucket for every row.
        writeWithBucketAssigner(table, row -> 0, GenericRow.of(1, 1));

        // The path directory is itself named like a bucket, so the bucket holding the files sits
        // below it: the scan starts from the look-alike directory, and an index file is a file of
        // the bucket it sits in rather than of the directory the scan starts from.
        Path payload = new Path(table.location(), "bucket-5/payload");
        long dataCount = 0L;
        long dataSize = 0L;
        long indexCount = 0L;
        long indexSize = 0L;
        for (FileStatus bucket : table.fileIO().listStatus(payload)) {
            if (!bucket.isDir()) {
                continue;
            }
            for (FileStatus file : table.fileIO().listFiles(bucket.getPath(), false)) {
                if (file.getPath().getName().startsWith("index-")) {
                    indexCount++;
                    indexSize += file.getLen();
                } else {
                    dataCount++;
                    dataSize += file.getLen();
                }
            }
        }
        assertThat(indexCount).isGreaterThan(0L);
        assertThat(dataCount).isGreaterThan(0L);

        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[DATA_COUNT]).isEqualTo(dataCount);
        assertThat(sizes[DATA_SIZE]).isEqualTo(dataSize);
        assertThat(sizes[INDEX_COUNT]).isEqualTo(indexCount);
        assertThat(sizes[INDEX_SIZE]).isEqualTo(indexSize);

        // The path directory holds the bucket, so a file sitting in the path directory itself is
        // in no bucket at all and stays out of the result.
        writeBytes(table, new Path(payload, "residue.parquet"), 7);
        assertThat(sizes(DEFAULT_TABLE_NAME)).isEqualTo(sizes);
    }

    @Test
    public void testABucketHoldingAnotherBucketCountsEachFileOnce() throws Exception {
        FileStoreTable table =
                createTable(DEFAULT_TABLE_NAME, schemaWith("data-file.path-directory", "bucket-0"));
        // The path directory is named like a bucket, so it is scanned as one and the bucket below
        // it is discovered as well.
        writeBytes(table, new Path(table.location(), "bucket-0/legacy.parquet"), 7);
        writeBytes(table, new Path(table.location(), "bucket-0/bucket-3/data.parquet"), 11);
        writeBytes(table, new Path(table.location(), "bucket-0/bucket-3/index-extra"), 13);

        assertThat(sizes(DEFAULT_TABLE_NAME)).containsExactly(0L, 0L, 2L, 18L, 1L, 13L);
    }

    @Test
    public void testUnrecognizedPathsAreIgnored() throws Exception {
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema());
        write(table, GenericRow.of(1));
        table.createTag("base", table.snapshotManager().latestSnapshot().id());
        table.createBranch("feature", "base");
        long[] base = sizes(DEFAULT_TABLE_NAME);

        Path location = table.location();
        writeBytes(table, new Path(location, "stray-root-file"), 7);
        writeBytes(table, new Path(location, "snapshot/snapshot-junk"), 11);
        writeBytes(table, new Path(location, "schema/junk"), 13);
        writeBytes(table, new Path(location, "tag/tag-junk"), 17);
        writeBytes(table, new Path(location, "changelog/changelog-junk"), 19);
        writeBytes(table, new Path(location, "branch/branch-feature/bucket-0/data.parquet"), 23);

        assertThat(sizes(DEFAULT_TABLE_NAME)).isEqualTo(base);
    }

    @Test
    public void testIndexPathDirectoryIsNotCountedTwice() throws Exception {
        FileStoreTable table =
                createTable(DEFAULT_TABLE_NAME, schemaWith("data-file.path-directory", "index"));
        write(table, GenericRow.of(1));
        Path bucket = new Path(table.location(), "index/bucket-0");
        long[] bucketFiles = physical(table, bucket);
        assertThat(bucketFiles[0]).isGreaterThan(0L);

        // The data directory is also the index directory, so its own files are index files while
        // the files below the bucket directory stay data files.
        long[] afterWrite = sizes(DEFAULT_TABLE_NAME);
        assertThat(afterWrite[DATA_COUNT]).isEqualTo(bucketFiles[0]);
        assertThat(afterWrite[DATA_SIZE]).isEqualTo(bucketFiles[1]);
        assertThat(afterWrite[INDEX_COUNT]).isZero();

        writeBytes(table, new Path(table.location(), "index/index-extra"), 19);
        writeBytes(table, new Path(table.location(), "index/stray"), 23);
        writeBytes(table, new Path(bucket, "nested/deep.parquet"), 29);

        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[INDEX_COUNT]).isEqualTo(2L);
        assertThat(sizes[INDEX_SIZE]).isEqualTo(42L);
        assertThat(sizes[DATA_COUNT]).isEqualTo(bucketFiles[0] + 1L);
        assertThat(sizes[DATA_SIZE]).isEqualTo(bucketFiles[1] + 29L);
    }

    @Test
    public void testDefaultLayoutStaysInScopeUnderAPathDirectory() throws Exception {
        FileStoreTable table =
                createTable(DEFAULT_TABLE_NAME, schemaWith("data-file.path-directory", "payload"));
        write(table, GenericRow.of(1));
        long[] custom = physical(table, new Path(table.location(), "payload/bucket-0"));
        assertThat(custom[0]).isGreaterThan(0L);
        long[] base = sizes(DEFAULT_TABLE_NAME);

        // Files in the default layout are still below the table location, so they count.
        writeBytes(table, new Path(table.location(), "bucket-0/data-orphan.parquet"), 17);
        // Only bucket directories are scanned, so a file outside them is out of scope.
        writeBytes(table, new Path(table.location(), "payload/residue.parquet"), 7);

        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[DATA_COUNT]).isEqualTo(base[DATA_COUNT] + 1L);
        assertThat(sizes[DATA_SIZE]).isEqualTo(base[DATA_SIZE] + 17L);
    }

    @Test
    public void testOnlyDirectoriesNamedLikeABucketAreScanned() throws Exception {
        FileStoreTable table =
                createTable(
                        DEFAULT_TABLE_NAME, schemaWith("data-file.path-directory", "bucket-data"));
        write(table, GenericRow.of(1));
        long[] base = sizes(DEFAULT_TABLE_NAME);
        assertThat(base[DATA_COUNT]).isGreaterThan(0L);

        // The path directory itself is not a bucket, and neither is a look-alike directory.
        writeBytes(table, new Path(table.location(), "bucket-data/residue.parquet"), 7);
        writeBytes(table, new Path(table.location(), "bucket-0.bak/data.parquet"), 7);
        // A postpone bucket is a real bucket directory.
        writeBytes(table, new Path(table.location(), "bucket-postpone/data.parquet"), 7);

        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[DATA_COUNT]).isEqualTo(base[DATA_COUNT] + 1L);
        assertThat(sizes[DATA_SIZE]).isEqualTo(base[DATA_SIZE] + 7L);
    }

    @Test
    public void testWrittenPartitionsAreSummed() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("a", DataTypes.STRING())
                        .column("b", DataTypes.INT())
                        .partitionKeys("a", "b")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.BUCKET_KEY.key(), "id")
                        .build();
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema);
        write(
                table,
                GenericRow.of(1, BinaryString.fromString("foo"), 1),
                GenericRow.of(2, BinaryString.fromString("foo"), 2),
                GenericRow.of(3, BinaryString.fromString("bar"), 1));

        long expectedCount = 0L;
        long expectedSize = 0L;
        for (String partition : Arrays.asList("a=foo/b=1", "a=foo/b=2", "a=bar/b=1")) {
            long[] files = physical(table, new Path(table.location(), partition + "/bucket-0"));
            assertThat(files[0]).isGreaterThan(0L);
            expectedCount += files[0];
            expectedSize += files[1];
        }

        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[DATA_COUNT]).isEqualTo(expectedCount);
        assertThat(sizes[DATA_SIZE]).isEqualTo(expectedSize);
    }

    @Test
    public void testOnlyDirectoriesOfTheDeclaredPartitionKeysAreScanned() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("pt", DataTypes.STRING())
                        .partitionKeys("pt")
                        .build();
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema);
        writeBytes(table, new Path(table.location(), "pt=foo/bucket-0/file"), 7);
        // Same depth and shape, but not a partition of this table.
        writeBytes(table, new Path(table.location(), "backup=foo/bucket-0/unrelated"), 7);

        assertThat(sizes(DEFAULT_TABLE_NAME)).containsExactly(0L, 0L, 1L, 7L, 0L, 0L);
    }

    @Test
    public void testPathDirectoryOutsideTheTableDirectoryIsRejected() throws Exception {
        for (String directory :
                Arrays.asList("/tmp/paimon-physical-files-size-escape", "../paimon-escape")) {
            createTable(DEFAULT_TABLE_NAME, schemaWith("data-file.path-directory", directory));
            Table systemTable = catalog.getTable(identifier(DEFAULT_TABLE_NAME + SYSTEM_TABLE));
            assertThatThrownBy(() -> readRows(systemTable))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("outside the table directory");
            catalog.dropTable(identifier(), true);
        }
    }

    @Test
    public void testExternalPathsAreOutsideTheScope() throws Exception {
        String externalRoot = tempPath.resolve("external").toUri().toString();
        FileStoreTable table =
                createTable(
                        DEFAULT_TABLE_NAME,
                        schemaWith("data-file.external-paths", externalRoot)
                                .option("data-file.external-paths.strategy", "round-robin"));
        write(table, GenericRow.of(1));

        assertThat(table.fileIO().listFiles(new Path(externalRoot), true)).isNotEmpty();
        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[DATA_COUNT]).isZero();
        assertThat(sizes[DATA_SIZE]).isZero();
        assertThat(sizes[MANIFEST_COUNT]).isGreaterThan(0L);
    }

    @Test
    public void testEntropyTemplatesAreOutsideTheScope() throws Exception {
        String externalRoot = tempPath.resolve("entropy").toUri().toString();
        FileStoreTable table =
                createTable(
                        DEFAULT_TABLE_NAME,
                        schemaWith(
                                        "data-file.external-paths",
                                        externalRoot + "/{hash}-{hash}/database.db/table")
                                .option(
                                        "data-file.external-paths.strategy",
                                        "entropy-inject-template"));
        write(table, GenericRow.of(1));

        assertThat(table.fileIO().listFiles(new Path(externalRoot), true)).isNotEmpty();
        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[DATA_COUNT]).isZero();
        assertThat(sizes[DATA_SIZE]).isZero();
    }

    @Test
    public void testDataEvolutionPayloadFilesCount() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.INT())
                        .option("row-tracking.enabled", "true")
                        .option("data-evolution.enabled", "true")
                        .build();
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema);
        write(table, GenericRow.of(1, 10, 20), GenericRow.of(2, 30, 40));
        long[] base = sizes(DEFAULT_TABLE_NAME);
        assertThat(base[DATA_COUNT]).isGreaterThan(0L);

        Path bucket = bucketPath(table);
        writeBytes(table, new Path(bucket, "data-00000000-0000-0000-0000-000000000004-0.blob"), 7);
        writeBytes(
                table,
                new Path(bucket, "data-00000000-0000-0000-0000-000000000005-0.vector.parquet"),
                11);
        writeBytes(
                table,
                new Path(bucket, "data-00000000-0000-0000-0000-000000000006-0.managed.blob"),
                13);

        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[DATA_COUNT]).isEqualTo(base[DATA_COUNT] + 3L);
        assertThat(sizes[DATA_SIZE]).isEqualTo(base[DATA_SIZE] + 31L);
    }

    @Test
    public void testCompactedFilesCountUntilPhysicalExpiration() throws Exception {
        FileStoreTable table =
                createTable(
                        DEFAULT_TABLE_NAME,
                        schemaWith("write-only", "true")
                                .option("snapshot.num-retained.min", "1")
                                .option("snapshot.num-retained.max", "10")
                                .option("compaction.min.file-num", "2"));
        write(table, GenericRow.of(1));
        write(table, GenericRow.of(2));
        Path bucket = bucketPath(table);
        List<Path> oldFiles = new ArrayList<>();
        for (FileStatus status : table.fileIO().listFiles(bucket, false)) {
            oldFiles.add(status.getPath());
        }
        assertThat(oldFiles).isNotEmpty();

        // The table writes without compacting, so a user triggered compaction needs a table that
        // is allowed to compact.
        compact(
                table.copy(Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "false")),
                BinaryRow.EMPTY_ROW,
                0);
        long compactedSnapshot = table.snapshotManager().latestSnapshot().id();
        for (Path oldFile : oldFiles) {
            assertThat(table.fileIO().exists(oldFile)).isTrue();
        }
        long[] beforeExpiration = sizes(DEFAULT_TABLE_NAME);

        ExpireSnapshotsImpl expire =
                (ExpireSnapshotsImpl)
                        table.newExpireSnapshots().config(table.coreOptions().expireConfig());
        int expired =
                expire.expireUntil(table.snapshotManager().earliestSnapshotId(), compactedSnapshot);
        assertThat(expired).isGreaterThan(0);
        for (Path oldFile : oldFiles) {
            assertThat(table.fileIO().exists(oldFile)).isFalse();
        }

        long[] afterExpiration = sizes(DEFAULT_TABLE_NAME);
        assertThat(afterExpiration[DATA_COUNT]).isLessThan(beforeExpiration[DATA_COUNT]);
        assertThat(afterExpiration[DATA_SIZE]).isLessThan(beforeExpiration[DATA_SIZE]);
    }

    @Test
    public void testBranchIdentifierReportsTheWholeTable() throws Exception {
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema());
        write(table, GenericRow.of(1));
        table.createTag("base", table.snapshotManager().latestSnapshot().id());
        table.createBranch("feature", "base");
        String branchTable = branchSystemTable("feature");

        long[] base = sizes(DEFAULT_TABLE_NAME);
        assertThat(base[DATA_COUNT]).isGreaterThan(0L);
        assertThat(sizes(branchTable)).isEqualTo(base);

        write(table, GenericRow.of(2));
        long[] afterMainWrite = sizes(DEFAULT_TABLE_NAME);
        assertThat(afterMainWrite[DATA_COUNT]).isGreaterThan(base[DATA_COUNT]);
        assertThat(sizes(branchTable)).isEqualTo(afterMainWrite);

        write(table.switchToBranch("feature"), GenericRow.of(3));
        long[] afterBranchWrite = sizes(DEFAULT_TABLE_NAME);
        assertThat(afterBranchWrite[DATA_COUNT]).isGreaterThan(afterMainWrite[DATA_COUNT]);
        assertThat(sizes(branchTable)).isEqualTo(afterBranchWrite);
    }

    @Test
    public void testReplacedPathDirectoryKeepsCountingItsFiles() throws Exception {
        FileStoreTable table =
                createTable(
                        DEFAULT_TABLE_NAME, schemaWith("data-file.path-directory", "payload_v1"));
        write(table, GenericRow.of(1));
        long[] old = physical(table, new Path(table.location(), "payload_v1"));
        assertThat(old[0]).isGreaterThan(0L);

        // REPLACE TABLE commits a new schema, so the path directory changes while the files written
        // under the previous value stay on storage until they are physically removed.
        SchemaUtils.forceCommit(
                table.schemaManager(),
                schemaWith("data-file.path-directory", "payload_v2").build());
        catalog.invalidateTable(identifier());
        table = getTable(identifier());
        long[] replacedOld = physical(table, new Path(table.location(), "payload_v1"));
        assertThat(replacedOld).isEqualTo(old);

        write(table, GenericRow.of(2));
        long[] newFiles = physical(table, new Path(table.location(), "payload_v2"));
        assertThat(newFiles[0]).isGreaterThan(0L);

        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[DATA_COUNT]).isEqualTo(old[0] + newFiles[0]);
        assertThat(sizes[DATA_SIZE]).isEqualTo(old[1] + newFiles[1]);
    }

    @Test
    public void testBranchKeepsItsOwnPathDirectoryAfterMainReplacesIt() throws Exception {
        FileStoreTable table =
                createTable(
                        DEFAULT_TABLE_NAME, schemaWith("data-file.path-directory", "payload_v1"));
        write(table, GenericRow.of(1));
        table.createTag("base", table.snapshotManager().latestSnapshot().id());
        table.createBranch("feature", "base");

        SchemaUtils.forceCommit(
                table.schemaManager(),
                schemaWith("data-file.path-directory", "payload_v2").build());
        catalog.invalidateTable(identifier());
        table = getTable(identifier());
        write(table, GenericRow.of(2));
        write(table.switchToBranch("feature"), GenericRow.of(3));

        long[] branchFiles = physical(table, new Path(table.location(), "payload_v1"));
        long[] mainFiles = physical(table, new Path(table.location(), "payload_v2"));
        assertThat(branchFiles[0]).isGreaterThan(0L);
        assertThat(mainFiles[0]).isGreaterThan(0L);

        long[] sizes = sizes(DEFAULT_TABLE_NAME);
        assertThat(sizes[DATA_COUNT]).isEqualTo(branchFiles[0] + mainFiles[0]);
        assertThat(sizes[DATA_SIZE]).isEqualTo(branchFiles[1] + mainFiles[1]);
    }

    @Test
    public void testBranchDirectoryWithoutASchemaDoesNotFailTheScan() throws Exception {
        FileStoreTable table = createTable(DEFAULT_TABLE_NAME, schema());
        write(table, GenericRow.of(1));
        table.createTag("base", table.snapshotManager().latestSnapshot().id());
        table.createBranch("feature", "base");
        long[] before = sizes(DEFAULT_TABLE_NAME);
        assertThat(before[DATA_COUNT]).isGreaterThan(0L);

        // A branch that is mid-creation or mid-drop: its directory is listed, its schema is gone.
        table.fileIO().delete(new Path(table.location(), "branch/branch-feature/schema"), true);
        assertThat(sizes(DEFAULT_TABLE_NAME)).isEqualTo(before);
    }

    @Test
    public void testQueryAuthTableIsRejected() throws Exception {
        createTable(DEFAULT_TABLE_NAME, schemaWith("query-auth.enabled", "true"));
        assertThatThrownBy(() -> catalog.getTable(identifier(DEFAULT_TABLE_NAME + SYSTEM_TABLE)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("query-auth table");
    }

    private static String branchSystemTable(String branch) {
        return DEFAULT_TABLE_NAME + SYSTEM_TABLE_SPLITTER + SYSTEM_BRANCH_PREFIX + branch;
    }

    private static Schema.Builder schema() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .option(CoreOptions.BUCKET.key(), "1")
                .option(CoreOptions.BUCKET_KEY.key(), "id");
    }

    private static Schema.Builder schemaWith(String key, String value) {
        return schema().option(key, value);
    }

    private FileStoreTable createTable(String tableName, Schema.Builder schema) throws Exception {
        catalog.createTable(identifier(tableName), schema.build(), false);
        return getTable(identifier(tableName));
    }

    private FileStoreTable createTable(String tableName, Schema schema) throws Exception {
        catalog.createTable(identifier(tableName), schema, false);
        return getTable(identifier(tableName));
    }

    private static Path bucketPath(FileStoreTable table) {
        return table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0);
    }

    private long[] sizes(String tableName) throws Exception {
        return readRow(catalog.getTable(identifier(tableName + SYSTEM_TABLE)));
    }

    private static long[] readRow(Table table) throws Exception {
        List<InternalRow> rows = readRows(table);
        assertThat(rows).hasSize(1);
        InternalRow row = rows.get(0);
        long[] sizes = new long[6];
        for (int i = 0; i < sizes.length; i++) {
            sizes[i] = row.getLong(i);
        }
        return sizes;
    }

    private static List<InternalRow> readRows(Table table) throws Exception {
        return readRows(table.newReadBuilder());
    }

    private static List<InternalRow> readRows(ReadBuilder readBuilder) throws Exception {
        RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan());
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(rows::add);
        return rows;
    }

    /** The file count and the size in bytes of everything under a directory, as storage sees it. */
    private static long[] physical(FileStoreTable table, Path directory) throws Exception {
        FileStatus[] files = table.fileIO().listFiles(directory, true);
        long size = 0L;
        for (FileStatus file : files) {
            size += file.getLen();
        }
        return new long[] {files.length, size};
    }

    private static void writeBytes(FileStoreTable table, Path path, int length) throws Exception {
        table.fileIO().mkdirs(path.getParent());
        try (OutputStream stream = table.fileIO().newOutputStream(path, false)) {
            stream.write(new byte[length]);
        }
    }
}
