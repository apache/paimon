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
import java.io.Serializable;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Sums the physical size and file count of the files under a table's own data directories.
 *
 * <p>Only directories below the table location are scanned. Files stored elsewhere, such as data on
 * external paths or files registered by {@code import_files} without being copied into the table
 * directory, are outside this scope.
 */
public final class TableStorageSizeCalculator implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final String UUID_PATTERN =
            "[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}";
    private static final Pattern TEMP_CHANGELOG =
            Pattern.compile("tmp-compacted-changelog-" + UUID_PATTERN);
    private static final Pattern TEMP_FILE = Pattern.compile("\\..+\\." + UUID_PATTERN + "\\.tmp");
    /**
     * A bucket directory is named by {@link FileStorePathFactory#relativeBucketPath}: the bucket
     * prefix plus {@code String.valueOf(bucket)}, or "postpone" for {@link
     * org.apache.paimon.table.BucketMode#POSTPONE_BUCKET}. Matching the whole name keeps look-alike
     * directories such as "bucket-0.bak" and a path directory named "bucket-data" out of the scan.
     * The number is not bounded by the current bucket count, so orphans in a bucket the table no
     * longer writes to are still counted.
     */
    private static final Pattern BUCKET_DIRECTORY =
            Pattern.compile(FileStorePathFactory.BUCKET_PATH_PREFIX + "(-?[0-9]+|postpone)");

    private final FileIO fileIO;
    private final List<String> partitionKeys;
    private final Set<Path> roots = new LinkedHashSet<>();

    public TableStorageSizeCalculator(FileStoreTable table) {
        fileIO = table.fileIO();
        partitionKeys = table.partitionKeys();
        Path location = table.location();
        // The table location is the table's own directory, so files in the default layout stay in
        // scope even when data-file.path-directory sends new files to a subdirectory.
        addRoot(location, location);
        addRoot(location, table.store().pathFactory().dataFilePath());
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
                        addRoot(location, new Path(location, directory));
                    }
                } catch (FileNotFoundException ignored) {
                    // Schema removed since listing.
                }
            }
        }
    }

    /**
     * Rejects a root outside the table location. {@code data-file.path-directory} is resolved
     * against the table location with {@link java.net.URI#resolve}, so an absolute value replaces
     * the table location and {@code ..} can climb out of it. Two tables configured with the same
     * escaping directory would then count each other's files, so refusing is the only way to keep
     * the result scoped to this table.
     */
    private void addRoot(Path location, Path root) {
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
        String base = trimTrailingSeparator(parent.getPath());
        String target = trimTrailingSeparator(child.getPath());
        return base.equals("/")
                ? target.startsWith("/")
                : target.equals(base) || target.startsWith(base + "/");
    }

    private static String trimTrailingSeparator(String path) {
        int end = path.length();
        while (end > 1 && path.charAt(end - 1) == '/') {
            end--;
        }
        return path.substring(0, end);
    }

    /** Discovers distinct bucket directories, shared by all table branches. */
    public List<Path> directories() throws IOException {
        Set<Path> buckets = new LinkedHashSet<>();
        for (Path root : roots) {
            discoverBuckets(root, partitionKeys.size(), buckets);
        }
        List<Path> result = new ArrayList<>();
        // A historical directory may nest inside the current one; descendants are then already
        // covered by the recursive listing of their ancestor.
        for (Path bucket : buckets) {
            Path parent = bucket.getParent();
            while (parent != null && !buckets.contains(parent)) {
                parent = parent.getParent();
            }
            if (parent == null) {
                result.add(bucket);
            }
        }
        return result;
    }

    private void discoverBuckets(Path root, int depth, Set<Path> buckets) throws IOException {
        try {
            RemoteIterator<FileStatus> statuses = fileIO.listStatusIterative(root);
            while (statuses.hasNext()) {
                FileStatus status = statuses.next();
                if (status.isDir()) {
                    Path path = status.getPath();
                    if (depth == 0) {
                        if (BUCKET_DIRECTORY.matcher(path.getName()).matches()
                                && isUnderDeclaredPartitions(path)) {
                            buckets.add(path);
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

    /** Returns the total bytes and the file count under one discovered bucket directory. */
    public Pair<Long, Long> calculate(Path bucket) throws IOException {
        long size = 0L;
        long count = 0L;
        try {
            RemoteIterator<FileStatus> statuses = fileIO.listFilesIterative(bucket, true);
            while (statuses.hasNext()) {
                FileStatus status = statuses.next();
                if (isInFlightTempFile(status.getPath().getName())) {
                    continue;
                }
                size = Math.addExact(size, status.getLen());
                count = Math.addExact(count, 1L);
            }
        } catch (FileNotFoundException ignored) {
            // Keep what was observed if the bucket disappears during listing.
        }
        return Pair.of(size, count);
    }

    /**
     * A writer's temporary file is not yet storage the table occupies. {@code
     * Path.createTempPath()} names it ".{originalName}.{UUID}.tmp", and an in-flight compacted
     * changelog is named "tmp-compacted-changelog-{UUID}" with nothing after the UUID. A file that
     * merely ends with ".tmp" is an ordinary file and counts.
     */
    private static boolean isInFlightTempFile(String name) {
        return TEMP_FILE.matcher(name).matches() || TEMP_CHANGELOG.matcher(name).matches();
    }
}
