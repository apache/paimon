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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.utils.Pair;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.paimon.utils.FileStorePathFactory.BUCKET_PATH_PREFIX;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.SensitiveConfigUtils.sanitizeUri;
import static org.apache.paimon.utils.ThreadPoolUtils.createCachedThreadPool;
import static org.apache.paimon.utils.ThreadPoolUtils.randomlyExecuteSequentialReturn;
import static org.apache.paimon.utils.ThreadPoolUtils.randomlyOnlyExecute;

/**
 * Local {@link OrphanFilesClean}, it will use thread pool to execute deletion.
 *
 * <p>Note that, this class will be used when the orphan clean mode is local, else orphan clean will
 * use distributed one. See `FlinkOrphanFilesClean` and `SparkOrphanFilesClean`.
 */
public class LocalOrphanFilesClean extends OrphanFilesClean {

    private final ThreadPoolExecutor executor;

    private final List<Path> deleteFiles;

    private final boolean dryRun;

    private final AtomicLong deletedFilesLenInBytes = new AtomicLong(0);

    private Set<String> candidateDeletes;

    public LocalOrphanFilesClean(FileStoreTable table) {
        this(table, System.currentTimeMillis() - TimeUnit.DAYS.toMillis(1));
    }

    public LocalOrphanFilesClean(FileStoreTable table, long olderThanMillis) {
        this(table, olderThanMillis, false);
    }

    public LocalOrphanFilesClean(FileStoreTable table, long olderThanMillis, boolean dryRun) {
        super(table, olderThanMillis, dryRun);
        this.deleteFiles = new ArrayList<>();
        this.executor =
                createCachedThreadPool(
                        table.coreOptions().fileOperationThreadNum(), "ORPHAN_FILES_CLEAN");
        this.dryRun = dryRun;
    }

    public CleanOrphanFilesResult clean()
            throws IOException, ExecutionException, InterruptedException {
        try (MaintenanceProgress progress =
                new MaintenanceProgress(
                        "operation=remove-orphans table="
                                + sanitizeUri(location.toUri().toString())
                                + " mode=local dry_run="
                                + dryRun,
                        "validate-branches")) {
            List<String> branches = validBranches();
            progress.add("branches_total", branches.size());

            // specially handle to clear snapshot dir
            progress.phase("clean-snapshot-and-changelog-directories");
            cleanSnapshotDir(branches, deleteFiles::add, deletedFilesLenInBytes::addAndGet);

            // get candidate files
            progress.phase("list-candidate-files");
            Map<String, Pair<Path, Long>> candidates = getCandidateDeletingFiles(progress);
            progress.add("candidate_files", candidates.size());
            if (candidates.isEmpty()) {
                progress.complete();
                return result();
            }
            candidateDeletes = new HashSet<>(candidates.keySet());

            // find used files
            progress.phase("read-referenced-files");
            Set<String> usedFiles =
                    branches.stream()
                            .flatMap(branch -> getUsedFiles(branch, progress).stream())
                            .collect(Collectors.toSet());
            progress.add("referenced_files", usedFiles.size());

            // delete unused files
            candidateDeletes.removeAll(usedFiles);
            progress.add("orphan_files", candidateDeletes.size());
            progress.phase("delete-orphan-files");
            for (String candidate : candidateDeletes) {
                Pair<Path, Long> deleteFileInfo = candidates.get(candidate);
                long item =
                        progress.startItem(
                                "delete-file "
                                        + sanitizeUri(deleteFileInfo.getLeft().toUri().toString()));
                try {
                    deletedFilesLenInBytes.addAndGet(deleteFileInfo.getRight());
                    cleanFile(deleteFileInfo.getLeft());
                } finally {
                    progress.finishItem(item);
                    progress.add("delete_calls_completed", 1);
                }
            }
            deleteFiles.addAll(
                    candidateDeletes.stream()
                            .map(candidates::get)
                            .map(Pair::getLeft)
                            .collect(Collectors.toList()));
            candidateDeletes.clear();

            // clean empty directory
            if (!dryRun) {
                progress.phase("clean-empty-directories");
                cleanEmptyDataDirectory(deleteFiles, progress);
            }

            progress.complete();
            return result();
        }
    }

    private CleanOrphanFilesResult result() {
        return new CleanOrphanFilesResult(
                deleteFiles.size(), deletedFilesLenInBytes.get(), deleteFiles);
    }

    private void cleanEmptyDataDirectory(List<Path> deleteFiles, MaintenanceProgress progress) {
        if (deleteFiles.isEmpty()) {
            return;
        }
        Set<Path> bucketDirs =
                deleteFiles.stream()
                        .map(Path::getParent)
                        .filter(path -> path.toString().contains(BUCKET_PATH_PREFIX))
                        .collect(Collectors.toSet());
        randomlyOnlyExecute(
                executor,
                path -> {
                    long item =
                            progress.startItem(
                                    "delete-empty-directory "
                                            + sanitizeUri(path.toUri().toString()));
                    try {
                        tryDeleteEmptyDirectory(path);
                    } finally {
                        progress.finishItem(item);
                        progress.add("empty_directory_delete_calls_completed", 1);
                    }
                },
                bucketDirs);

        // Clean partition directory individually to avoiding conflicts
        Set<Path> partitionDirs =
                bucketDirs.stream().map(Path::getParent).collect(Collectors.toSet());
        tryCleanDataDirectory(partitionDirs, partitionKeysNum);
    }

    private void collectWithoutDataFile(
            String branch,
            Consumer<String> usedFileConsumer,
            Consumer<String> manifestConsumer,
            MaintenanceProgress progress)
            throws IOException {
        Set<Snapshot> snapshots = safelyGetAllSnapshots(branch);
        progress.add("snapshots_total", snapshots.size());
        randomlyOnlyExecute(
                executor,
                snapshot -> {
                    long item =
                            progress.startItem(
                                    "read-snapshot branch=" + branch + " id=" + snapshot.id());
                    try {
                        collectWithoutDataFile(
                                branch, snapshot, usedFileConsumer, manifestConsumer);
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    } finally {
                        progress.finishItem(item);
                        progress.add("snapshots_read", 1);
                    }
                },
                snapshots);
    }

    private Set<String> getUsedFiles(String branch, MaintenanceProgress progress) {
        Set<String> usedFiles = ConcurrentHashMap.newKeySet();
        ManifestFile manifestFile =
                table.switchToBranch(branch).store().manifestFileFactory().create();
        try {
            Set<String> manifests = ConcurrentHashMap.newKeySet();
            collectWithoutDataFile(branch, usedFiles::add, manifests::add, progress);
            progress.add("manifests_total", manifests.size());
            randomlyOnlyExecute(
                    executor,
                    manifestName -> {
                        long item =
                                progress.startItem(
                                        "read-manifest branch=" + branch + " file=" + manifestName);
                        try {
                            retryReadingFiles(
                                            () -> manifestFile.readWithIOException(manifestName),
                                            Collections.<ManifestEntry>emptyList())
                                    .stream()
                                    .map(ManifestEntry::file)
                                    .forEach(
                                            f -> {
                                                if (candidateDeletes.contains(f.fileName())) {
                                                    usedFiles.add(f.fileName());
                                                }
                                                f.extraFiles().stream()
                                                        .filter(candidateDeletes::contains)
                                                        .forEach(usedFiles::add);
                                            });
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        } finally {
                            progress.finishItem(item);
                            progress.add("manifests_read", 1);
                        }
                    },
                    manifests);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        return usedFiles;
    }

    /**
     * Get all the candidate deleting files in the specified directories and filter them by
     * olderThanMillis.
     */
    private Map<String, Pair<Path, Long>> getCandidateDeletingFiles(MaintenanceProgress progress) {
        List<Path> fileDirs = listPaimonFileDirs();
        Set<Path> emptyDirs = Collections.synchronizedSet(new HashSet<>());
        Iterator<Pair<Path, Long>> allFilesInfo =
                randomlyExecuteSequentialReturn(
                        executor, pathProcessor(emptyDirs, progress), fileDirs);
        Map<String, Pair<Path, Long>> result = new HashMap<>();
        while (allFilesInfo.hasNext()) {
            Pair<Path, Long> fileInfo = allFilesInfo.next();
            result.put(fileInfo.getLeft().getName(), fileInfo);
        }

        // delete empty dir
        while (!dryRun && !emptyDirs.isEmpty()) {
            Set<Path> newEmptyDir = new HashSet<>();
            for (Path emptyDir : emptyDirs) {
                try {
                    if (!table.location().equals(emptyDir) && fileIO.delete(emptyDir, false)) {
                        // recursive cleaning
                        newEmptyDir.add(emptyDir.getParent());
                    }
                } catch (IOException ignored) {
                }
            }
            emptyDirs = newEmptyDir;
        }

        return result;
    }

    private Function<Path, List<Pair<Path, Long>>> pathProcessor(
            Set<Path> emptyDirs, MaintenanceProgress progress) {
        return path -> {
            long item =
                    progress.startItem("list-candidates " + sanitizeUri(path.toUri().toString()));
            try {
                List<FileStatus> files = tryBestListingDirs(path);

                if (files.isEmpty()) {
                    try {
                        FileStatus dirStatus = fileIO.getFileStatus(path);
                        if (oldEnough(dirStatus)) {
                            emptyDirs.add(path);
                        }
                    } catch (IOException e) {
                        LOG.warn(
                                "IOException during check dirStatus for {}, ignore it",
                                sanitizeUri(path.toUri().toString()),
                                e);
                    }
                    return Collections.emptyList();
                }

                return files.stream()
                        .filter(status -> !status.isDir())
                        .filter(status -> !isManagedBlobPack(status.getPath()))
                        .filter(this::oldEnough)
                        .map(status -> Pair.of(status.getPath(), status.getLen()))
                        .collect(Collectors.toList());
            } finally {
                progress.finishItem(item);
                progress.add("candidate_directories_scanned", 1);
            }
        };
    }

    public static List<LocalOrphanFilesClean> createOrphanFilesCleans(
            Catalog catalog,
            String databaseName,
            @Nullable String tableName,
            long olderThanMillis,
            @Nullable Integer parallelism,
            boolean dryRun)
            throws Catalog.DatabaseNotExistException, Catalog.TableNotExistException {
        List<String> tableNames = Collections.singletonList(tableName);
        if (tableName == null || "*".equals(tableName)) {
            tableNames = catalog.listTables(databaseName);
        }

        Map<String, String> dynamicOptions =
                parallelism == null
                        ? Collections.emptyMap()
                        : new HashMap<String, String>() {
                            {
                                put(
                                        CoreOptions.FILE_OPERATION_THREAD_NUM.key(),
                                        parallelism.toString());
                            }
                        };

        List<LocalOrphanFilesClean> orphanFilesCleans = new ArrayList<>(tableNames.size());
        for (String t : tableNames) {
            Identifier identifier = new Identifier(databaseName, t);
            Table table = catalog.getTable(identifier).copy(dynamicOptions);
            checkArgument(
                    table instanceof FileStoreTable,
                    "Only FileStoreTable supports remove-orphan-files action. The table type is '%s'.",
                    table.getClass().getName());

            orphanFilesCleans.add(
                    new LocalOrphanFilesClean((FileStoreTable) table, olderThanMillis, dryRun));
        }

        return orphanFilesCleans;
    }

    public static CleanOrphanFilesResult executeDatabaseOrphanFiles(
            Catalog catalog,
            String databaseName,
            @Nullable String tableName,
            long olderThanMillis,
            @Nullable Integer parallelism,
            boolean dryRun)
            throws Catalog.DatabaseNotExistException, Catalog.TableNotExistException {
        return executeDatabaseOrphanFiles(
                catalog, databaseName, tableName, olderThanMillis, parallelism, dryRun, null);
    }

    public static CleanOrphanFilesResult executeDatabaseOrphanFiles(
            Catalog catalog,
            String databaseName,
            @Nullable String tableName,
            long olderThanMillis,
            @Nullable Integer parallelism,
            boolean dryRun,
            @Nullable Predicate partitionFilter)
            throws Catalog.DatabaseNotExistException, Catalog.TableNotExistException {
        checkArgument(
                partitionFilter == null || (tableName != null && !"*".equals(tableName)),
                "Partition filtering only supports a single table.");
        List<LocalOrphanFilesClean> tableCleans =
                createOrphanFilesCleans(
                        catalog, databaseName, tableName, olderThanMillis, parallelism, dryRun);

        ExecutorService executorService =
                Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());
        List<Future<CleanOrphanFilesResult>> tasks = new ArrayList<>(tableCleans.size());
        for (LocalOrphanFilesClean clean : tableCleans) {
            clean.withPartitionFilter(partitionFilter);
            tasks.add(executorService.submit(clean::clean));
        }

        long deletedFileCount = 0;
        long deletedFileTotalLenInBytes = 0;
        for (Future<CleanOrphanFilesResult> task : tasks) {
            try {
                deletedFileCount += task.get().getDeletedFileCount();
                deletedFileTotalLenInBytes += task.get().getDeletedFileTotalLenInBytes();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            } catch (ExecutionException e) {
                throw new RuntimeException(e);
            }
        }

        executorService.shutdownNow();
        return new CleanOrphanFilesResult(deletedFileCount, deletedFileTotalLenInBytes);
    }
}
