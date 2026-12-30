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

package org.apache.paimon.utils;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.RemoteIterator;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.regex.Pattern;

/**
 * Counts the physical files a table occupies on storage, classified into manifest, data and index
 * files.
 *
 * <p>Every file is classified by where it lives, not by what a snapshot references, so files a
 * snapshot no longer references are still counted until they are physically removed. Files that do
 * not match one of the recognized layouts are ignored, and so are files stored outside the table
 * location, such as data on external paths or files registered by {@code import_files} without
 * being copied into the table directory.
 */
public final class PhysicalFilesSizeCalculator {

    /**
     * A bucket directory is named by {@link FileStorePathFactory#relativeBucketPath}: the bucket
     * prefix plus {@code String.valueOf(bucket)}, or "postpone" for {@link
     * org.apache.paimon.table.BucketMode#POSTPONE_BUCKET}. A bucket is therefore never negative:
     * unaware bucket mode writes bucket 0 and the only negative bucket, the postpone bucket, is
     * written as "postpone". Matching the whole name keeps look-alike directories such as
     * "bucket-0.bak", "bucket--2" and a path directory named "bucket-data" out of the scan. The
     * number is not bounded by the current bucket count, so orphans in a bucket the table no longer
     * writes to are still counted.
     */
    private static final Pattern BUCKET_DIRECTORY =
            Pattern.compile(FileStorePathFactory.BUCKET_PATH_PREFIX + "([0-9]+|postpone)");

    private final FileStoreTable table;
    private final FileIO fileIO;
    private final List<String> partitionKeys;

    /** Stores references only, so that no file is touched before {@link #calculate()}. */
    public PhysicalFilesSizeCalculator(FileStoreTable table) {
        this.table = table;
        this.fileIO = table.fileIO();
        this.partitionKeys = table.partitionKeys();
    }

    public PhysicalFilesSize calculate() throws IOException {
        FileStorePathFactory pathFactory = table.store().pathFactory();
        PhysicalFilesSize size = new PhysicalFilesSize();

        // Manifest files, manifest lists and index manifests all live directly under "manifest";
        // anything else there, such as a temporary file, is not counted.
        forEachDirectFile(
                pathFactory.manifestPath(),
                status -> {
                    String name = status.getPath().getName();
                    if (name.startsWith(FileStorePathFactory.MANIFEST_PREFIX)
                            || name.startsWith(FileStorePathFactory.MANIFEST_LIST_PREFIX)
                            || name.startsWith(FileStorePathFactory.INDEX_MANIFEST_PREFIX)) {
                        size.addManifest(status.getLen());
                    }
                });
        forEachDirectFile(
                pathFactory.statisticsPath(), status -> size.addManifest(status.getLen()));
        forEachDirectFile(pathFactory.indexPath(), status -> size.addIndex(status.getLen()));

        Set<Path> roots = dataRoots();
        Set<String> rootPaths = new LinkedHashSet<>();
        for (Path root : roots) {
            rootPaths.add(directoryKey(root));
        }
        Map<String, Path> buckets = new LinkedHashMap<>();
        for (Path root : roots) {
            discoverBuckets(root, partitionKeys.size(), buckets);
        }

        for (Path bucket : buckets.values()) {
            forEachFileInBucket(
                    bucket,
                    buckets.keySet(),
                    rootPaths,
                    (directory, status) -> {
                        // Only a file sitting directly in the bucket being scanned can be an index
                        // file. A deeper file is an ordinary file of the directory it sits in, even
                        // when that directory happens to be named like a bucket.
                        if (directory.equals(bucket)
                                && status.getPath()
                                        .getName()
                                        .startsWith(FileStorePathFactory.INDEX_PREFIX)) {
                            size.addIndex(status.getLen());
                        } else {
                            size.addData(status.getLen());
                        }
                    });
        }
        return size;
    }

    /**
     * The form in which the file system reports a path. A file system may answer a relative request
     * with an absolute path, so a relative path is resolved through the file system before it is
     * compared with the paths of a listing. An absolute path is used as it is, which keeps the
     * common case free of an extra status call.
     */
    private String directoryKey(Path path) throws IOException {
        String value = pathOf(path);
        if (value.startsWith("/")) {
            return value;
        }
        try {
            return pathOf(fileIO.getFileStatus(path).getPath());
        } catch (FileNotFoundException e) {
            // A path that does not exist is never part of a listing.
            return value;
        }
    }

    /**
     * Visits the files directly in a directory. A file system may return the path itself when it is
     * a regular file rather than a directory, and such a file is not a file of the directory, so
     * the parent of every status is checked.
     */
    private void forEachDirectFile(Path directory, Consumer<FileStatus> consumer)
            throws IOException {
        String directoryPath = directoryKey(directory);
        try {
            RemoteIterator<FileStatus> statuses = fileIO.listStatusIterative(directory);
            while (statuses.hasNext()) {
                FileStatus status = statuses.next();
                if (status.isDir()) {
                    continue;
                }
                Path parent = status.getPath().getParent();
                if (parent != null && pathOf(parent).equals(directoryPath)) {
                    consumer.accept(status);
                }
            }
        } catch (FileNotFoundException ignored) {
            // Missing paths and concurrent directory cleanup contribute no more files.
        }
    }

    /**
     * Visits every file below a bucket directory, without descending into a directory that is
     * scanned on its own: another discovered bucket, or a data root below the bucket. A bucket
     * directory may hold a data path directory, and a data path directory may be named like a
     * bucket, so the ownership of a nested directory is decided by the roots and buckets rather
     * than by where the scan started. That keeps a file counted exactly once and leaves a file that
     * sits in no bucket at all out of the result.
     */
    private void forEachFileInBucket(
            Path bucket,
            Set<String> buckets,
            Set<String> roots,
            BiConsumer<Path, FileStatus> consumer)
            throws IOException {
        Deque<Path> pending = new ArrayDeque<>();
        pending.add(bucket);
        while (!pending.isEmpty()) {
            Path directory = pending.poll();
            try {
                RemoteIterator<FileStatus> statuses = fileIO.listStatusIterative(directory);
                while (statuses.hasNext()) {
                    FileStatus status = statuses.next();
                    if (!status.isDir()) {
                        consumer.accept(directory, status);
                        continue;
                    }
                    String path = pathOf(status.getPath());
                    if (buckets.contains(path) || roots.contains(path)) {
                        continue;
                    }
                    pending.add(status.getPath());
                }
            } catch (FileNotFoundException ignored) {
                // Missing paths and concurrent directory cleanup contribute no more files.
            }
        }
    }

    /** Discovers distinct bucket directories, shared by all table branches. */
    private void discoverBuckets(Path root, int depth, Map<String, Path> buckets)
            throws IOException {
        try {
            RemoteIterator<FileStatus> statuses = fileIO.listStatusIterative(root);
            while (statuses.hasNext()) {
                FileStatus status = statuses.next();
                if (status.isDir()) {
                    Path path = status.getPath();
                    if (depth == 0) {
                        if (BUCKET_DIRECTORY.matcher(path.getName()).matches()
                                && isUnderDeclaredPartitions(path)) {
                            buckets.putIfAbsent(pathOf(path), path);
                        }
                    } else if (path.getName().contains("=")) {
                        discoverBuckets(path, depth - 1, buckets);
                    }
                }
            }
        } catch (FileNotFoundException ignored) {
            // Missing paths and concurrent directory cleanup contribute no more files.
        }
    }

    /**
     * A directory at the partition depth is not necessarily a partition of this table: any
     * directory whose name contains "=" sits there, such as a "backup=foo" next to "pt=foo". The
     * bucket's ancestors must spell the declared partition keys, in order, so a look-alike
     * directory is left out while a legal partition no snapshot references is still counted.
     */
    private boolean isUnderDeclaredPartitions(Path bucket) {
        return partitionKeys.isEmpty()
                || PartitionPathUtils.extractPartitionSpecFromPath(
                                bucket.getParent(), partitionKeys)
                        != null;
    }

    private Set<Path> dataRoots() {
        Path location = table.location();
        Set<Path> roots = new LinkedHashSet<>();
        // The table location is the table's own directory, so files in the default layout stay in
        // scope even when data-file.path-directory sends new files to a subdirectory.
        addRoot(roots, location, location);
        addRoot(roots, location, table.store().pathFactory().dataFilePath());
        // REPLACE TABLE commits a new schema, so data-file.path-directory can change during the
        // life of a table even though ALTER cannot change it. Files written under an earlier
        // value keep occupying storage until they are physically removed, so every value any
        // schema version was configured with is a root. Branches share the table location, so
        // their schema chains are read as well.
        Set<String> branches = new HashSet<>(table.branchManager().branches());
        branches.add(Identifier.DEFAULT_MAIN_BRANCH);
        for (String branch : branches) {
            SchemaManager schemas = table.schemaManager().copyWithBranch(branch);
            for (Long id : schemas.listAllIds()) {
                try {
                    String directory =
                            new CoreOptions(schemas.tryGetSchema(id).options())
                                    .dataFilePathDirectory();
                    if (directory != null) {
                        addRoot(roots, location, new Path(location, directory));
                    }
                } catch (FileNotFoundException ignored) {
                    // Schema removed since listing.
                }
            }
        }
        return roots;
    }

    /**
     * Rejects a root outside the table location. {@code data-file.path-directory} is resolved
     * against the table location with {@link java.net.URI#resolve}, so an absolute value replaces
     * the table location and {@code ..} can climb out of it. Two tables configured with the same
     * escaping directory would then count each other's files, so refusing is the only way to keep
     * the result scoped to this table.
     */
    private static void addRoot(Set<Path> roots, Path location, Path root) {
        Preconditions.checkArgument(
                isWithin(location, root),
                "data-file.path-directory of table '%s' resolves to '%s', which is outside the "
                        + "table directory. Only files below the table location are counted.",
                location,
                root);
        roots.add(root);
    }

    private static boolean isWithin(Path location, Path candidate) {
        URI parent = location.toUri();
        URI child = candidate.toUri();
        if (!Objects.equals(parent.getScheme(), child.getScheme())
                || !Objects.equals(parent.getAuthority(), child.getAuthority())) {
            return false;
        }
        String base = pathOf(location);
        String target = pathOf(candidate);
        return base.equals("/")
                ? target.startsWith("/")
                : target.equals(base) || target.startsWith(base + "/");
    }

    private static String pathOf(Path path) {
        String uriPath = path.toUri().getPath();
        int end = uriPath.length();
        while (end > 1 && uriPath.charAt(end - 1) == '/') {
            end--;
        }
        return uriPath.substring(0, end);
    }

    /** The file count and the size in bytes of each category of physical files. */
    public static final class PhysicalFilesSize {

        private long manifestFileCount;
        private long manifestFileSize;
        private long dataFileCount;
        private long dataFileSize;
        private long indexFileCount;
        private long indexFileSize;

        private void addManifest(long size) {
            manifestFileCount = Math.addExact(manifestFileCount, 1L);
            manifestFileSize = Math.addExact(manifestFileSize, size);
        }

        private void addData(long size) {
            dataFileCount = Math.addExact(dataFileCount, 1L);
            dataFileSize = Math.addExact(dataFileSize, size);
        }

        private void addIndex(long size) {
            indexFileCount = Math.addExact(indexFileCount, 1L);
            indexFileSize = Math.addExact(indexFileSize, size);
        }

        public long manifestFileCount() {
            return manifestFileCount;
        }

        public long manifestFileSize() {
            return manifestFileSize;
        }

        public long dataFileCount() {
            return dataFileCount;
        }

        public long dataFileSize() {
            return dataFileSize;
        }

        public long indexFileCount() {
            return indexFileCount;
        }

        public long indexFileSize() {
            return indexFileSize;
        }
    }
}
