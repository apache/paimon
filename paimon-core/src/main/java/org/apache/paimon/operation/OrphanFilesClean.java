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

import org.apache.paimon.Snapshot;
import org.apache.paimon.blob.ManagedBlobReferenceFile;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.IsNull;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.PartitionPredicateVisitor;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ChangelogManager;
import org.apache.paimon.utils.DateTimeUtils;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.InternalRowPartitionComputer;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.PartitionPathUtils;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.SupplierWithIOException;
import org.apache.paimon.utils.TagManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.Serializable;
import java.time.DateTimeException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static java.util.Collections.emptyList;
import static org.apache.paimon.append.dataevolution.SerializationAssignment.planFile;
import static org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH;
import static org.apache.paimon.utils.ChangelogManager.CHANGELOG_PREFIX;
import static org.apache.paimon.utils.FileStorePathFactory.BUCKET_PATH_PREFIX;
import static org.apache.paimon.utils.HintFileUtils.EARLIEST;
import static org.apache.paimon.utils.HintFileUtils.LATEST;
import static org.apache.paimon.utils.SensitiveConfigUtils.sanitizeUri;
import static org.apache.paimon.utils.SnapshotManager.SNAPSHOT_PREFIX;
import static org.apache.paimon.utils.StringUtils.isNullOrWhitespaceOnly;
import static org.apache.paimon.utils.TypeUtils.castFromString;

/**
 * To remove the data files and metadata files that are not used by table (so-called "orphan
 * files").
 *
 * <p>It will ignore exception when listing all files because it's OK to not delete unread files.
 *
 * <p>To avoid deleting newly written files, it only deletes orphan files older than {@code
 * olderThanMillis} (1 day by default).
 *
 * <p>To avoid conflicting with snapshot expiration, tag deletion and rollback, it will skip the
 * snapshot/tag when catching {@link FileNotFoundException} in the process of listing used files.
 *
 * <p>To avoid deleting files that are used but not read by mistaken, it will stop removing process
 * when failed to read used files.
 */
public abstract class OrphanFilesClean implements Serializable {

    protected static final Logger LOG = LoggerFactory.getLogger(OrphanFilesClean.class);

    protected static final int READ_FILE_RETRY_NUM = 3;
    protected static final int READ_FILE_RETRY_INTERVAL = 5;

    protected final FileStoreTable table;
    protected final FileIO fileIO;
    protected final long olderThanMillis;
    protected final boolean dryRun;
    protected final int partitionKeysNum;
    protected final Path location;

    @Nullable private org.apache.paimon.predicate.Predicate partitionFilter;
    private final List<org.apache.paimon.predicate.Predicate> partitionPrefixFilters =
            new ArrayList<>();
    private final Map<String, String> partitionEqualValues = new HashMap<>();

    public OrphanFilesClean(FileStoreTable table, long olderThanMillis, boolean dryRun) {
        this.table = table;
        this.fileIO = table.fileIO();
        this.partitionKeysNum = table.partitionKeys().size();
        this.location = table.location();
        this.olderThanMillis = olderThanMillis;
        this.dryRun = dryRun;
    }

    /**
     * Restrict candidate data files to physical partitions matching a predicate bound to {@link
     * org.apache.paimon.schema.TableSchema#logicalPartitionType()}. Referenced files are still
     * collected from every retained snapshot, tag and branch. Table-wide metadata is not cleaned
     * when a partition filter is set.
     */
    public OrphanFilesClean withPartitionFilter(
            @Nullable org.apache.paimon.predicate.Predicate filter) {
        Preconditions.checkArgument(
                filter == null || partitionKeysNum > 0,
                "Partition filtering requires a partitioned table.");
        Preconditions.checkArgument(
                filter == null
                        || filter.visit(new PartitionPredicateVisitor(table.partitionKeys())),
                "Only partition predicates are supported.");
        if (filter != null) {
            validatePartitionLiterals(filter);
        }
        partitionFilter = filter;
        partitionPrefixFilters.clear();
        partitionEqualValues.clear();
        if (filter == null) {
            return this;
        }

        List<org.apache.paimon.predicate.Predicate> conjuncts = PredicateBuilder.splitAnd(filter);
        for (int depth = 1; depth <= partitionKeysNum; depth++) {
            PartitionPredicateVisitor visitor =
                    new PartitionPredicateVisitor(table.partitionKeys().subList(0, depth));
            partitionPrefixFilters.add(
                    PredicateBuilder.andNullable(
                            conjuncts.stream()
                                    .filter(predicate -> predicate.visit(visitor))
                                    .collect(Collectors.toList())));
        }

        RowType partitionType = table.schema().logicalPartitionType();
        InternalRowPartitionComputer computer =
                new InternalRowPartitionComputer(
                        table.coreOptions().partitionDefaultName(),
                        partitionType,
                        table.partitionKeys().toArray(new String[0]),
                        table.coreOptions().legacyPartitionName());
        for (org.apache.paimon.predicate.Predicate predicate : conjuncts) {
            if (predicate instanceof LeafPredicate) {
                LeafPredicate leaf = (LeafPredicate) predicate;
                if (leaf.function() instanceof Equal || leaf.function() instanceof IsNull) {
                    GenericRow row = new GenericRow(partitionKeysNum);
                    if (leaf.function() instanceof Equal) {
                        row.setField(leaf.index(), leaf.literals().get(0));
                    }
                    partitionEqualValues.put(
                            leaf.fieldName(),
                            computer.generatePartValues(row).get(leaf.fieldName()));
                }
            }
        }
        return this;
    }

    private void validatePartitionLiterals(org.apache.paimon.predicate.Predicate filter) {
        if (filter instanceof CompoundPredicate) {
            ((CompoundPredicate) filter).children().forEach(this::validatePartitionLiterals);
        } else if (filter instanceof LeafPredicate) {
            List<Object> literals = ((LeafPredicate) filter).literals();
            Preconditions.checkArgument(
                    literals == null
                            || literals.stream()
                                    .noneMatch(
                                            literal ->
                                                    literal instanceof BinaryString
                                                            && isNullOrWhitespaceOnly(
                                                                    literal.toString())),
                    "Blank string partition literals are not supported because null, empty and "
                            + "whitespace values share the default partition directory. "
                            + "Use IS NULL to select that shared directory.");
        }
    }

    protected boolean hasPartitionFilter() {
        return partitionFilter != null;
    }

    protected List<String> validBranches() {
        List<String> branches = table.branchManager().branches();

        List<String> abnormalBranches = new ArrayList<>();
        for (String branch : branches) {
            SchemaManager schemaManager = table.schemaManager().copyWithBranch(branch);
            if (!schemaManager.latest().isPresent()) {
                abnormalBranches.add(branch);
            }
        }
        if (!abnormalBranches.isEmpty()) {
            throw new RuntimeException(
                    String.format(
                            "Branches %s have no schemas. Orphan files cleaning aborted. "
                                    + "Please check these branches manually.",
                            abnormalBranches));
        }
        branches.add(DEFAULT_MAIN_BRANCH);
        return branches;
    }

    protected void cleanSnapshotDir(
            List<String> branches,
            Consumer<Path> deletedFilesConsumer,
            Consumer<Long> deletedFilesLenInBytesConsumer) {
        for (String branch : branches) {
            cleanBranchSnapshotDir(branch, deletedFilesConsumer, deletedFilesLenInBytesConsumer);
        }
    }

    protected void cleanBranchSnapshotDir(
            String branch,
            Consumer<Path> deletedFilesConsumer,
            Consumer<Long> deletedFilesLenInBytesConsumer) {
        if (hasPartitionFilter()) {
            return;
        }
        try (MaintenanceProgress progress =
                new MaintenanceProgress(
                        "operation=remove-orphans table="
                                + sanitizeUri(location.toUri().toString())
                                + " branch="
                                + branch
                                + " dry_run="
                                + dryRun,
                        "clean-snapshot-and-changelog-directories")) {
            LOG.info("Start to clean snapshot directory of branch {}.", branch);
            FileStoreTable branchTable = table.switchToBranch(branch);
            SnapshotManager snapshotManager = branchTable.snapshotManager();
            ChangelogManager changelogManager = branchTable.changelogManager();

            // specially handle the snapshot directory
            List<Pair<Path, Long>> nonSnapshotFiles =
                    tryGetNonSnapshotFiles(snapshotManager.snapshotDirectory(), this::oldEnough);
            progress.add("snapshot_directory_candidates", nonSnapshotFiles.size());
            nonSnapshotFiles.forEach(
                    nonSnapshotFile ->
                            cleanFile(
                                    nonSnapshotFile,
                                    deletedFilesConsumer,
                                    deletedFilesLenInBytesConsumer));

            // specially handle the changelog directory
            List<Pair<Path, Long>> nonChangelogFiles =
                    tryGetNonChangelogFiles(changelogManager.changelogDirectory(), this::oldEnough);
            progress.add("changelog_directory_candidates", nonChangelogFiles.size());
            nonChangelogFiles.forEach(
                    nonChangelogFile ->
                            cleanFile(
                                    nonChangelogFile,
                                    deletedFilesConsumer,
                                    deletedFilesLenInBytesConsumer));
            LOG.info("End to clean snapshot directory of branch {}.", branch);
            progress.complete();
        }
    }

    private List<Pair<Path, Long>> tryGetNonSnapshotFiles(
            Path snapshotDirectory, Predicate<FileStatus> fileStatusFilter) {
        return listPathWithFilter(snapshotDirectory, fileStatusFilter, nonSnapshotFileFilter());
    }

    private List<Pair<Path, Long>> tryGetNonChangelogFiles(
            Path changelogDirectory, Predicate<FileStatus> fileStatusFilter) {
        return listPathWithFilter(changelogDirectory, fileStatusFilter, nonChangelogFileFilter());
    }

    private List<Pair<Path, Long>> listPathWithFilter(
            Path directory, Predicate<FileStatus> fileStatusFilter, Predicate<Path> fileFilter) {
        List<FileStatus> statuses = tryBestListingDirs(directory);
        return statuses.stream()
                .filter(status -> !status.isDir())
                .filter(fileStatusFilter)
                .filter(status -> fileFilter.test(status.getPath()))
                .map(status -> Pair.of(status.getPath(), status.getLen()))
                .collect(Collectors.toList());
    }

    private static Predicate<Path> nonSnapshotFileFilter() {
        return path -> {
            String name = path.getName();
            return !name.startsWith(SNAPSHOT_PREFIX)
                    && !name.equals(EARLIEST)
                    && !name.equals(LATEST);
        };
    }

    private static Predicate<Path> nonChangelogFileFilter() {
        return path -> {
            String name = path.getName();
            return !name.startsWith(CHANGELOG_PREFIX)
                    && !name.equals(EARLIEST)
                    && !name.equals(LATEST);
        };
    }

    private void cleanFile(
            Pair<Path, Long> deleteFileInfo,
            Consumer<Path> deletedFilesConsumer,
            Consumer<Long> deletedFilesLenInBytesConsumer) {
        Path filePath = deleteFileInfo.getLeft();
        Long fileSize = deleteFileInfo.getRight();
        deletedFilesConsumer.accept(filePath);
        deletedFilesLenInBytesConsumer.accept(fileSize);
        cleanFile(filePath);
    }

    protected void cleanFile(Path path) {
        if (isManagedBlobPack(path)) {
            return;
        }

        if (!dryRun) {
            try {
                if (fileIO.isDir(path)) {
                    LOG.error(
                            "Refusing to delete directory {} in orphan file cleanup. "
                                    + "This indicates a bug in candidate collection.",
                            path);
                } else {
                    fileIO.deleteQuietly(path);
                }
            } catch (IOException e) {
                LOG.warn("Failed to check whether {} is directory, skip deleting it.", path, e);
            }
        }
    }

    protected boolean isManagedBlobPack(Path path) {
        return path.getName().endsWith(ManagedBlobReferenceFile.MANAGED_BLOB_SUFFIX);
    }

    protected Set<Snapshot> safelyGetAllSnapshots(String branch) throws IOException {
        FileStoreTable branchTable = table.switchToBranch(branch);
        SnapshotManager snapshotManager = branchTable.snapshotManager();
        ChangelogManager changelogManager = branchTable.changelogManager();
        TagManager tagManager = branchTable.tagManager();
        Set<Snapshot> readSnapshots = new HashSet<>(snapshotManager.safelyGetAllSnapshots());
        readSnapshots.addAll(tagManager.taggedSnapshots());
        readSnapshots.addAll(changelogManager.safelyGetAllChangelogs());
        return readSnapshots;
    }

    protected void collectWithoutDataFile(
            String branch,
            Snapshot snapshot,
            Consumer<String> usedFileConsumer,
            Consumer<String> manifestConsumer)
            throws IOException {
        Consumer<Pair<String, Boolean>> usedFileWithFlagConsumer =
                fileAndFlag -> {
                    if (fileAndFlag.getRight()) {
                        manifestConsumer.accept(fileAndFlag.getLeft());
                    }
                    usedFileConsumer.accept(fileAndFlag.getLeft());
                };
        collectWithoutDataFileWithManifestFlag(branch, snapshot, usedFileWithFlagConsumer);
    }

    protected void collectWithoutDataFileWithManifestFlag(
            String branch,
            Snapshot snapshot,
            Consumer<Pair<String, Boolean>> usedFileWithFlagConsumer)
            throws IOException {
        FileStoreTable branchTable = table.switchToBranch(branch);
        ManifestList manifestList = branchTable.store().manifestListFactory().create();
        IndexFileHandler indexFileHandler = branchTable.store().newIndexFileHandler();
        List<ManifestFileMeta> manifestFileMetas = new ArrayList<>();
        // changelog manifest
        if (snapshot.changelogManifestList() != null) {
            usedFileWithFlagConsumer.accept(Pair.of(snapshot.changelogManifestList(), false));
            manifestFileMetas.addAll(
                    retryReadingFiles(
                            () ->
                                    manifestList.readWithIOException(
                                            snapshot.changelogManifestList()),
                            emptyList()));
        }

        // delta manifest
        if (snapshot.deltaManifestList() != null) {
            usedFileWithFlagConsumer.accept(Pair.of(snapshot.deltaManifestList(), false));
            manifestFileMetas.addAll(
                    retryReadingFiles(
                            () -> manifestList.readWithIOException(snapshot.deltaManifestList()),
                            emptyList()));
        }

        // base manifest
        usedFileWithFlagConsumer.accept(Pair.of(snapshot.baseManifestList(), false));
        manifestFileMetas.addAll(
                retryReadingFiles(
                        () -> manifestList.readWithIOException(snapshot.baseManifestList()),
                        emptyList()));

        // collect manifests
        for (ManifestFileMeta manifest : manifestFileMetas) {
            usedFileWithFlagConsumer.accept(Pair.of(manifest.fileName(), true));
            if (manifest.extraFiles() != null) {
                for (String extraFile : manifest.extraFiles()) {
                    usedFileWithFlagConsumer.accept(Pair.of(extraFile, false));
                }
            }
        }

        // index files
        String indexManifest = snapshot.indexManifest();
        if (indexManifest != null && indexFileHandler.existsManifest(indexManifest)) {
            usedFileWithFlagConsumer.accept(Pair.of(indexManifest, false));
            retryReadingFiles(
                            () -> indexFileHandler.readManifestWithIOException(indexManifest),
                            Collections.<IndexManifestEntry>emptyList())
                    .stream()
                    .map(IndexManifestEntry::indexFile)
                    .map(IndexFileMeta::fileName)
                    .forEach(name -> usedFileWithFlagConsumer.accept(Pair.of(name, false)));
        }

        String reassignPlan = planFile(snapshot);
        if (reassignPlan != null) {
            usedFileWithFlagConsumer.accept(Pair.of(reassignPlan, false));
        }

        // statistic file
        if (snapshot.statistics() != null) {
            usedFileWithFlagConsumer.accept(Pair.of(snapshot.statistics(), false));
        }
    }

    /** List directories that contains data files and manifest files. */
    protected List<Path> listPaimonFileDirs() {
        FileStorePathFactory pathFactory = table.store().pathFactory();
        return listPaimonFileDirs(
                table.fullName(),
                pathFactory.manifestPath().toString(),
                pathFactory.indexPath().toString(),
                pathFactory.statisticsPath().toString(),
                pathFactory.dataFilePath().toString(),
                partitionKeysNum,
                table.store().options().dataFileExternalPaths());
    }

    protected List<Path> listPaimonFileDirs(
            String tableName,
            String manifestPath,
            String indexPath,
            String statisticsPath,
            String dataFilePath,
            int partitionKeysNum,
            String dataFileExternalPaths) {
        try (MaintenanceProgress progress =
                new MaintenanceProgress(
                        "operation=remove-orphans table="
                                + sanitizeUri(location.toUri().toString()),
                        "discover-partition-and-bucket-directories")) {
            LOG.info("Start: listing paimon file directories for table [{}]", tableName);
            long start = System.currentTimeMillis();
            List<Path> paimonFileDirs = new ArrayList<>();

            if (!hasPartitionFilter()) {
                paimonFileDirs.add(new Path(manifestPath));
                paimonFileDirs.add(new Path(indexPath));
                paimonFileDirs.add(new Path(statisticsPath));
            }
            paimonFileDirs.addAll(listFileDirs(new Path(dataFilePath), partitionKeysNum, progress));

            // add external data paths
            if (dataFileExternalPaths != null) {
                String[] externalPathArr = dataFileExternalPaths.split(",");
                for (String externalPath : externalPathArr) {
                    paimonFileDirs.addAll(
                            listFileDirs(new Path(externalPath), partitionKeysNum, progress));
                }
            }
            LOG.info(
                    "End list paimon file directories for table [{}] spend [{}] ms",
                    tableName,
                    System.currentTimeMillis() - start);
            progress.add("directories_found", paimonFileDirs.size());
            progress.complete();
            return paimonFileDirs;
        }
    }

    /**
     * List directories that contains data files. The argument level is used to control recursive
     * depth.
     */
    private List<Path> listFileDirs(Path dir, int level, MaintenanceProgress progress) {
        if (hasPartitionFilter()) {
            return listPartitionFileDirs(dir, level, new LinkedHashMap<>(), progress);
        }
        List<FileStatus> dirs = listDirsWithProgress(dir, progress);

        if (level == 0) {
            // return bucket paths
            return filterDirs(dirs, p -> p.getName().startsWith(BUCKET_PATH_PREFIX));
        }

        List<Path> partitionPaths = filterDirs(dirs, p -> p.getName().contains("="));

        List<Path> result = new ArrayList<>();
        for (Path partitionPath : partitionPaths) {
            List<Path> sub = listFileDirs(partitionPath, level - 1, progress);
            if (sub.isEmpty()) {
                // Empty partition (no bucket subdirs), include for empty-dir cleanup
                LOG.info("Found empty partition directory for cleanup: {}", partitionPath);
                result.add(partitionPath);
            } else {
                result.addAll(sub);
            }
        }
        return result;
    }

    private List<Path> listPartitionFileDirs(
            Path dir,
            int level,
            LinkedHashMap<String, String> partitionSpec,
            MaintenanceProgress progress) {
        if (!partitionSpec.isEmpty()) {
            org.apache.paimon.predicate.Predicate prefixFilter =
                    partitionPrefixFilters.get(partitionSpec.size() - 1);
            if (prefixFilter != null) {
                RowType partitionType = table.schema().logicalPartitionType();
                GenericRow row = new GenericRow(partitionKeysNum);
                for (Map.Entry<String, String> entry : partitionSpec.entrySet()) {
                    String name = entry.getKey();
                    Object value;
                    try {
                        value =
                                partitionValue(
                                        entry.getValue(), partitionType.getField(name).type());
                    } catch (IllegalArgumentException | DateTimeException e) {
                        LOG.warn("Skipping unparseable partition directory {}.", dir, e);
                        return emptyList();
                    }
                    row.setField(partitionType.getFieldNames().indexOf(name), value);
                }
                if (!prefixFilter.test(row)) {
                    return emptyList();
                }
            }
        }

        if (level == 0) {
            List<FileStatus> dirs = listDirsWithProgress(dir, progress);
            if (dirs.isEmpty()) {
                try {
                    if (fileIO.getFileStatus(dir).isDir()) {
                        return Collections.singletonList(dir);
                    }
                } catch (IOException e) {
                    LOG.debug("Failed to check directory {}, skip it.", dir, e);
                }
            }
            return filterDirs(dirs, p -> p.getName().startsWith(BUCKET_PATH_PREFIX));
        }

        String partitionKey = table.partitionKeys().get(partitionKeysNum - level);
        if (partitionEqualValues.containsKey(partitionKey)) {
            String value = partitionEqualValues.get(partitionKey);
            LinkedHashMap<String, String> nextSpec = new LinkedHashMap<>(partitionSpec);
            nextSpec.put(partitionKey, value);
            LinkedHashMap<String, String> pathSpec = new LinkedHashMap<>();
            pathSpec.put(partitionKey, value);
            return listPartitionFileDirs(
                    new Path(dir, PartitionPathUtils.generatePartitionPath(pathSpec)),
                    level - 1,
                    nextSpec,
                    progress);
        }

        List<Path> result = new ArrayList<>();
        for (FileStatus status : listDirsWithProgress(dir, progress)) {
            if (!status.isDir()) {
                continue;
            }
            String name = status.getPath().getName();
            int separator = name.indexOf('=');
            if (separator <= 0
                    || !partitionKey.equals(
                            PartitionPathUtils.unescapePathName(name.substring(0, separator)))) {
                continue;
            }
            LinkedHashMap<String, String> nextSpec = new LinkedHashMap<>(partitionSpec);
            nextSpec.put(
                    partitionKey,
                    PartitionPathUtils.unescapePathName(name.substring(separator + 1)));
            result.addAll(listPartitionFileDirs(status.getPath(), level - 1, nextSpec, progress));
        }
        return result;
    }

    private List<FileStatus> listDirsWithProgress(Path dir, MaintenanceProgress progress) {
        long item = progress.startItem(sanitizeUri(dir.toUri().toString()));
        try {
            return tryBestListingDirs(dir);
        } finally {
            progress.finishItem(item);
            progress.add("directory_list_calls_completed", 1);
        }
    }

    private Object partitionValue(String value, DataType type) {
        if (table.coreOptions().partitionDefaultName().equals(value)) {
            return null;
        }
        if (table.coreOptions().legacyPartitionName()) {
            switch (type.getTypeRoot()) {
                case DATE:
                case TIME_WITHOUT_TIME_ZONE:
                    return Integer.parseInt(value);
                case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                    // Legacy names use Timestamp.toString(), which formats the UTC value.
                    return DateTimeUtils.parseTimestampData(
                            value, DataTypeChecks.getPrecision(type));
                default:
                    break;
            }
        }
        return castFromString(value, type);
    }

    private List<Path> filterDirs(List<FileStatus> statuses, Predicate<Path> filter) {
        List<Path> filtered = new ArrayList<>();

        for (FileStatus status : statuses) {
            Path path = status.getPath();
            if (status.isDir() && filter.test(path)) {
                filtered.add(path);
            }
            // ignore unknown dirs
        }

        return filtered;
    }

    /**
     * If failed to list directory, just return an empty result because it's OK to not delete them.
     */
    protected List<FileStatus> tryBestListingDirs(Path dir) {
        try {
            if (!fileIO.exists(dir)) {
                return emptyList();
            }

            return retryReadingFiles(
                    () -> {
                        FileStatus[] s = fileIO.listStatus(dir);
                        return s == null ? emptyList() : Arrays.asList(s);
                    },
                    emptyList());
        } catch (IOException e) {
            LOG.warn(
                    "Failed to list directory {}, skip it; orphan cleanup may be incomplete.",
                    sanitizeUri(dir.toUri().toString()),
                    e);
            return emptyList();
        }
    }

    /**
     * Retry reading files when {@link IOException} was thrown by the reader. If the exception is
     * {@link FileNotFoundException}, return default value. Finally, if retry times reaches the
     * limits, rethrow the IOException.
     */
    protected static <T> T retryReadingFiles(SupplierWithIOException<T> reader, T defaultValue)
            throws IOException {
        int retryNumber = 0;
        IOException caught = null;
        while (retryNumber++ < READ_FILE_RETRY_NUM) {
            try {
                return reader.get();
            } catch (FileNotFoundException e) {
                return defaultValue;
            } catch (IOException e) {
                caught = e;
            }
            try {
                TimeUnit.MILLISECONDS.sleep(READ_FILE_RETRY_INTERVAL);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }

        throw caught;
    }

    protected boolean oldEnough(FileStatus status) {
        return status.getModificationTime() < olderThanMillis;
    }

    public static long olderThanMillis(@Nullable String olderThan) {
        if (isNullOrWhitespaceOnly(olderThan)) {
            return System.currentTimeMillis() - TimeUnit.DAYS.toMillis(1);
        } else {
            Timestamp parsedTimestampData =
                    DateTimeUtils.parseTimestampData(olderThan, 3, TimeZone.getDefault());
            Preconditions.checkArgument(
                    parsedTimestampData.compareTo(
                                    Timestamp.fromEpochMillis(System.currentTimeMillis()))
                            < 0,
                    "The arg olderThan must be less than now, because dataFiles that are currently being written and not referenced by snapshots will be mistakenly cleaned up.");

            return parsedTimestampData.getMillisecond();
        }
    }

    /** Try to clean empty data directories. */
    protected void tryCleanDataDirectory(Set<Path> dataDirs, int maxLevel) {
        for (int level = 0; level < maxLevel; level++) {
            dataDirs =
                    dataDirs.stream()
                            .filter(this::tryDeleteEmptyDirectory)
                            .map(Path::getParent)
                            .collect(Collectors.toSet());
        }
    }

    public boolean tryDeleteEmptyDirectory(Path path) {
        if (dryRun) {
            return false;
        }

        try {
            return fileIO.delete(path, false);
        } catch (IOException e) {
            return false;
        }
    }

    /** Cleaner to clean files. */
    public interface FileCleaner extends Serializable {

        void clean(String table, Path path);
    }
}
