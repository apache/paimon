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
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Pattern;

import static org.apache.paimon.fs.TemplateEntropyInjectExternalPathProvider.HASH_PLACEHOLDER;

/** Lists physical data and changelog files, including files unreferenced by table metadata. */
public final class TableStorageSizeCalculator implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final String COMPACTED_CHANGELOG_TEMP_PREFIX = "tmp-compacted-changelog-";
    private static final int UUID_LENGTH = 36;

    private final FileIO fileIO;
    private final int partitionDepth;
    private final Set<Path> roots = new LinkedHashSet<>();
    private final Set<String> dataPrefixes = new HashSet<>();
    private final Set<String> changelogPrefixes = new HashSet<>();

    public TableStorageSizeCalculator(FileStoreTable table) {
        fileIO = table.fileIO();
        partitionDepth = table.partitionKeys().size();
        dataPrefixes.add(CoreOptions.DATA_FILE_PREFIX.defaultValue());
        changelogPrefixes.add(CoreOptions.CHANGELOG_FILE_PREFIX.defaultValue());
        addOptions(table.location(), table.coreOptions());
        Set<String> branches = new HashSet<>(table.branchManager().branches());
        branches.add(Identifier.DEFAULT_MAIN_BRANCH);
        for (String branch : branches) {
            SchemaManager schemas = table.schemaManager().copyWithBranch(branch);
            for (Long id : schemas.listAllIds()) {
                try {
                    addOptions(
                            table.location(), new CoreOptions(schemas.tryGetSchema(id).options()));
                } catch (FileNotFoundException ignored) {
                    // A schema file may disappear after its ID was listed.
                }
            }
        }
    }

    private void addOptions(Path tablePath, CoreOptions options) {
        String directory = options.dataFilePathDirectory();
        roots.add(directory == null ? tablePath : new Path(tablePath, directory));
        for (Path external : options.dataFileExternalPathList()) {
            roots.add(directory == null ? external : new Path(external, directory));
        }
        dataPrefixes.add(options.dataFilePrefix());
        changelogPrefixes.add(options.changelogFilePrefix());
    }

    /** Discovers distinct bucket directories, shared by all table branches. */
    public List<Path> directories() throws IOException {
        Set<Path> buckets = new LinkedHashSet<>();
        for (Path root : roots) {
            for (Path expanded : expandRoot(root)) {
                discoverBuckets(expanded, partitionDepth, buckets);
            }
        }
        List<Path> result = new ArrayList<>();
        // Configured and historical roots may overlap; descendants are scanned with their ancestor.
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
        if (depth == 0) {
            buckets.addAll(listDirectories(root, name -> name.startsWith("bucket-")));
        } else {
            for (Path partition : listDirectories(root, name -> name.contains("="))) {
                discoverBuckets(partition, depth - 1, buckets);
            }
        }
    }

    private List<Path> expandRoot(Path root) throws IOException {
        String template = root.toString();
        int hash = template.indexOf(HASH_PLACEHOLDER);
        if (hash < 0) {
            return Collections.singletonList(root);
        }
        // Entropy templates expand to four binary directory components (4/4/4/8 bits).
        // Keep this layout in sync with EntropyInjectExternalPathProvider.computeHash.
        // Only follow existing hash directories and the table-specific suffix, never other tables.
        int slash = template.lastIndexOf('/', hash);
        String prefix = template.substring(slash + 1, hash);
        String remaining = template.substring(hash + HASH_PLACEHOLDER.length());
        int nextSlash = remaining.indexOf('/');
        String suffix = nextSlash < 0 ? remaining : remaining.substring(0, nextSlash);
        if (suffix.contains(HASH_PLACEHOLDER)) {
            // "{hash}-{hash}" merges the last directory of the first hash with the first
            // directory of the second one, so this four-level walk cannot enumerate it.
            throw new IOException(
                    "External path template '"
                            + template
                            + "' places two '"
                            + HASH_PLACEHOLDER
                            + "' placeholders in one directory name, which table_storage_size "
                            + "cannot enumerate.");
        }
        List<Path> paths = Collections.singletonList(new Path(template.substring(0, slash + 1)));
        for (int level = 0; level < 4; level++) {
            String expression =
                    (level == 0 ? Pattern.quote(prefix) : "")
                            + (level == 3 ? "[01]{8}" : "[01]{4}")
                            + (level == 3 ? Pattern.quote(suffix) : "");
            Pattern pattern = Pattern.compile(expression);
            List<Path> children = new ArrayList<>();
            for (Path path : paths) {
                children.addAll(listDirectories(path, name -> pattern.matcher(name).matches()));
            }
            paths = children;
        }
        List<Path> expanded = new ArrayList<>();
        for (Path path : paths) {
            String[] hashParts = new String[4];
            Path component = path;
            for (int level = 3; level >= 0; level--) {
                hashParts[level] = component.getName();
                component = component.getParent();
            }
            hashParts[0] = hashParts[0].substring(prefix.length());
            hashParts[3] = hashParts[3].substring(0, hashParts[3].length() - suffix.length());
            expanded.add(new Path(template.replace(HASH_PLACEHOLDER, String.join("/", hashParts))));
        }
        return expanded;
    }

    private List<Path> listDirectories(Path path, Predicate<String> include) throws IOException {
        List<Path> result = new ArrayList<>();
        try {
            RemoteIterator<FileStatus> statuses = fileIO.listStatusIterative(path);
            while (statuses.hasNext()) {
                FileStatus status = statuses.next();
                if (status.isDir() && include.test(status.getPath().getName())) {
                    result.add(status.getPath());
                }
            }
        } catch (FileNotFoundException ignored) {
            // Missing paths and concurrent directory cleanup contribute no more files.
        }
        return result;
    }

    /** Returns data bytes and dedicated changelog bytes under one discovered bucket directory. */
    public Pair<Long, Long> calculate(Path bucket) throws IOException {
        long dataSize = 0L;
        long changelogSize = 0L;
        try {
            // Recursive listing keeps only one page in memory on file systems that paginate
            // (HadoopFileIO and the S3/OSS/OBS/Jindo implementations); the default implementation
            // still materializes one directory at a time.
            RemoteIterator<FileStatus> statuses = fileIO.listFilesIterative(bucket, true);
            while (statuses.hasNext()) {
                FileStatus status = statuses.next();
                Path path = status.getPath();
                String name = path.getName();
                // Path.createTempPath() ends with ".tmp" and in-flight compacted changelog
                // files are named "tmp-compacted-changelog-{UUID}". Both are skipped before
                // prefix matching, because a temp file of a data file shares that file's prefix.
                if (name.endsWith(".tmp") || isCompactedChangelogTempFile(name)) {
                    continue;
                }
                if (inHiddenDirectory(bucket, path)) {
                    continue;
                }
                if (isAuxiliaryFile(name)) {
                    continue;
                }
                boolean data = matchesPrefix(name, dataPrefixes);
                boolean changelog = matchesPrefix(name, changelogPrefixes);
                if (data && changelog) {
                    throw new IOException("Ambiguous data and changelog prefixes for " + path);
                }
                if (changelog
                        || (CompactedChangelogPathResolver.isCompactedChangelogPath(path)
                                && name.contains("$"))) {
                    changelogSize = Math.addExact(changelogSize, status.getLen());
                } else if (data) {
                    dataSize = Math.addExact(dataSize, status.getLen());
                } else if (!name.startsWith(".") && FileType.classify(path) == FileType.DATA) {
                    // A configured prefix may itself start with ".", so prefix matching
                    // decides first; hidden files matching no prefix stay excluded.
                    dataSize = Math.addExact(dataSize, status.getLen());
                }
            }
        } catch (FileNotFoundException ignored) {
            // Keep sizes already observed if the bucket disappears during listing.
        }
        return Pair.of(dataSize, changelogSize);
    }

    /** Recursive listing does not skip hidden directories, so check the relative segments. */
    private static boolean inHiddenDirectory(Path bucket, Path file) {
        String bucketPath = bucket.toString();
        String filePath = file.toString();
        if (!filePath.startsWith(bucketPath)) {
            return false;
        }
        String relative = filePath.substring(bucketPath.length());
        int lastSlash = relative.lastIndexOf('/');
        if (lastSlash < 0) {
            return false;
        }
        for (String segment : relative.substring(0, lastSlash).split("/")) {
            if (!segment.isEmpty() && segment.startsWith(".")) {
                return true;
            }
        }
        return false;
    }

    /**
     * In-flight compacted changelog files are named "tmp-compacted-changelog-{UUID}" with nothing
     * after the UUID, while a real data file always continues with "-{N}.{ext}". Requiring the
     * exact UUID shape keeps a configured prefix that starts with "tmp-compacted-changelog-" from
     * hiding its own data files.
     */
    private static boolean isCompactedChangelogTempFile(String name) {
        if (!name.startsWith(COMPACTED_CHANGELOG_TEMP_PREFIX)) {
            return false;
        }
        String uuid = name.substring(COMPACTED_CHANGELOG_TEMP_PREFIX.length());
        if (uuid.length() != UUID_LENGTH) {
            return false;
        }
        for (int i = 0; i < UUID_LENGTH; i++) {
            char c = uuid.charAt(i);
            if (i == 8 || i == 13 || i == 18 || i == 23) {
                if (c != '-') {
                    return false;
                }
            } else if (!isHexDigit(c)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isHexDigit(char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
    }

    private static boolean isAuxiliaryFile(String name) {
        // Checksum sidecars sit next to data files and would otherwise match the data prefix.
        // Row-store sidecars ("<data file>.row") are not auxiliary: they hold a full copy of the
        // rows, so they count as data like the native row-format data files do.
        return name.endsWith(DataFilePathFactory.INDEX_PATH_SUFFIX)
                || name.endsWith(".blobref")
                || name.endsWith(".crc")
                || (name.startsWith("index-") && !name.contains("."));
    }

    private static boolean matchesPrefix(String name, Set<String> prefixes) {
        for (String prefix : prefixes) {
            if (name.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }
}
