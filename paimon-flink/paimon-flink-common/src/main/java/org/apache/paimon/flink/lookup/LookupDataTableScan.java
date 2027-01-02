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

package org.apache.paimon.flink.lookup;

import org.apache.paimon.Changelog;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataTableStreamScan;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.snapshot.AllDeltaFollowUpScanner;
import org.apache.paimon.table.source.snapshot.BoundedChecker;
import org.apache.paimon.table.source.snapshot.ChangelogFollowUpScanner;
import org.apache.paimon.table.source.snapshot.FollowUpScanner;
import org.apache.paimon.table.source.snapshot.FullStartingScanner;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.table.source.snapshot.SnapshotReaderImpl;
import org.apache.paimon.table.source.snapshot.StartingScanner;
import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.SimpleFileReader;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.paimon.CoreOptions.StartupMode;
import static org.apache.paimon.flink.lookup.LookupFileStoreTable.LookupStreamScanMode;
import static org.apache.paimon.operation.FileStoreCommit.LOOKUP_COMPACT_FROM_OVERWRITE;

/**
 * {@link org.apache.paimon.table.source.StreamTableScan} implementation for lookup streaming
 * planning.
 */
public class LookupDataTableScan extends DataTableStreamScan {

    private static final Logger LOG = LoggerFactory.getLogger(LookupDataTableScan.class);

    private final FileStoreTable table;
    private final StartupMode startupMode;
    private final LookupStreamScanMode lookupScanMode;

    @Nullable private List<BinaryRow> scanPartitions = null;

    // Only level-0 files skipped at bootstrap can belong to a pending overwrite. A later
    // overwrite reopens the cache. On restore we do not know which files were skipped.
    @Nullable private Set<String> skippedLevelZeroFiles;

    public LookupDataTableScan(
            FileStoreTable table,
            SnapshotReader snapshotReader,
            LookupStreamScanMode lookupScanMode) {
        super(
                table.schema(),
                table.schemaManager(),
                table.coreOptions(),
                snapshotReader,
                table.snapshotManager(),
                table.changelogManager(),
                table.supportStreamingReadOverwrite(),
                table.catalogEnvironment().tableQueryAuth(table.coreOptions()),
                !table.schema().primaryKeys().isEmpty());
        CoreOptions options = table.coreOptions();

        this.table = table;
        this.startupMode = options.startupMode();
        this.lookupScanMode = lookupScanMode;
        dropStats();

        if (options.bucket() == BucketMode.POSTPONE_BUCKET) {
            snapshotReader.onlyReadRealBuckets();
        }
    }

    @Override
    public boolean readRetainedChangelog() {
        // Lookup scans may need data manifests for file monitoring or overwrite detection.
        // Keep their existing discovery rule instead of enabling automatic changelog discovery.
        return options().changelogLifecycleDecoupled();
    }

    public void setScanPartitions(List<BinaryRow> scanPartitions) {
        this.scanPartitions = scanPartitions;
    }

    @Override
    @Nullable
    protected SnapshotReader.Plan handleOverwriteSnapshot(Snapshot snapshot) {
        SnapshotReader.Plan plan = super.handleOverwriteSnapshot(snapshot);
        if (plan != null) {
            return plan;
        }

        if (shouldReopen(snapshot)) {
            LOG.info("Dim table found OVERWRITE snapshot {}, reopen.", snapshot.id());
            throw new ReopenException();
        } else {
            return null;
        }
    }

    private boolean shouldReopen(Snapshot snapshot) {
        if (scanPartitions == null) {
            return true;
        }

        List<ManifestFileMeta> manifests =
                table.manifestListReader().read(snapshot.deltaManifestList());
        SimpleFileReader<ManifestEntry> manifestReader = table.manifestFileReader();
        for (ManifestFileMeta manifest : manifests) {
            List<ManifestEntry> entries = manifestReader.read(manifest.fileName());
            for (ManifestEntry entry : entries) {
                BinaryRow partition = entry.partition();
                if (scanPartitions.contains(partition)) {
                    return true;
                }
            }
        }

        return false;
    }

    @Override
    protected StartingScanner createStartingScanner(boolean isStreaming) {
        if (startupMode == StartupMode.COMPACTED_FULL) {
            return super.createStartingScanner(isStreaming);
        }
        if (lookupScanMode != LookupStreamScanMode.CHANGELOG
                || options().changelogProducer() != CoreOptions.ChangelogProducer.LOOKUP) {
            return new FullStartingScanner(snapshotReader.snapshotManager());
        }
        return new FullStartingScanner(snapshotReader.snapshotManager()) {
            @Override
            public Result scan(SnapshotReader reader) {
                SnapshotReader configured = configure(reader);
                if (configured == null) {
                    return new NoSnapshot();
                }
                if (!(configured instanceof SnapshotReaderImpl)) {
                    return StartingScanner.fromPlan(configured.read());
                }

                // Keep the reader's shard filter. Only live files skipped by this shard can
                // belong to a pending overwrite from an older writer.
                Set<String> skipped = new HashSet<>();
                configured.withLevelFilter(Filter.alwaysTrue());
                Filter<ManifestEntry> visible =
                        entry -> {
                            if (entry.level() > 0) {
                                return true;
                            }
                            skipped.add(entry.fileName());
                            return false;
                        };
                SnapshotReader.Plan plan = ((SnapshotReaderImpl) configured).read(visible);
                skippedLevelZeroFiles = skipped;
                return StartingScanner.fromPlan(plan);
            }
        };
    }

    @Override
    public void restore(@Nullable Long nextSnapshotId) {
        super.restore(nextSnapshotId);
        skippedLevelZeroFiles = null;
    }

    @Override
    protected FollowUpScanner createFollowUpScanner() {
        switch (lookupScanMode) {
            case CHANGELOG:
                FollowUpScanner scanner = super.createFollowUpScanner();
                if (scanner instanceof ChangelogFollowUpScanner
                        && options().changelogProducer() == CoreOptions.ChangelogProducer.LOOKUP) {
                    return new LookupChangelogFollowUpScanner();
                }
                return scanner;
            case FILE_MONITOR:
                return new AllDeltaFollowUpScanner();
            case COMPACT_DELTA_MONITOR:
                return new CompactionDiffFollowUpScanner();
            default:
                throw new UnsupportedOperationException(
                        "Unknown lookup stream scan mode: " + lookupScanMode.name());
        }
    }

    private class LookupChangelogFollowUpScanner extends ChangelogFollowUpScanner {

        @Override
        public boolean shouldScanSnapshot(Snapshot snapshot) {
            if (super.shouldScanSnapshot(snapshot)) {
                return true;
            }
            if (snapshot.commitKind() != Snapshot.CommitKind.COMPACT) {
                return false;
            }
            String fromOverwrite =
                    snapshot.properties() == null
                            ? null
                            : snapshot.properties().get(LOOKUP_COMPACT_FROM_OVERWRITE);
            boolean overwrite = "true".equals(fromOverwrite);
            if ("false".equals(fromOverwrite)
                    || (!overwrite
                            && skippedLevelZeroFiles != null
                            && skippedLevelZeroFiles.isEmpty())) {
                return false;
            }
            if (snapshot instanceof Changelog) {
                // A retained changelog may no longer have data manifests.
                throw new ReopenException();
            }
            // Inspect data files without retaining value filters from the previous changelog.
            snapshotReader.withMode(ScanMode.DELTA);
            try {
                ManifestEntry input = findLevelZero(snapshot, FileKind.DELETE, null);
                return input != null && (overwrite || isOverwriteCompaction(snapshot, input));
            } catch (FileNotFoundException expired) {
                throw new ReopenException();
            } catch (RuntimeException e) {
                if (ExceptionUtils.findThrowable(e, FileNotFoundException.class).isPresent()) {
                    throw new ReopenException();
                }
                throw e;
            }
        }

        private boolean isOverwriteCompaction(Snapshot snapshot, ManifestEntry input)
                throws FileNotFoundException {
            if (skippedLevelZeroFiles != null
                    && !skippedLevelZeroFiles.contains(input.fileName())) {
                return false;
            }
            // Older writers do not record the compaction source. Stop at the commit that added
            // the input file, even when a standalone compactor has no earlier commit.
            for (long id = snapshot.id() - 1; id >= Snapshot.FIRST_SNAPSHOT_ID; id--) {
                Snapshot previous = snapshotReader.snapshotManager().tryGetSnapshot(id);
                if ((previous.commitKind() == Snapshot.CommitKind.APPEND
                                || previous.commitKind() == Snapshot.CommitKind.OVERWRITE)
                        && findLevelZero(previous, FileKind.ADD, input) != null) {
                    return previous.commitKind() == Snapshot.CommitKind.OVERWRITE
                            && previous.commitUser().equals(snapshot.commitUser())
                            && previous.commitIdentifier() == snapshot.commitIdentifier();
                }
            }
            throw new ReopenException();
        }

        @Override
        public SnapshotReader.Plan scan(Snapshot snapshot, SnapshotReader reader) {
            if (snapshot.changelogManifestList() != null) {
                return super.scan(snapshot, reader);
            }

            // Bootstrap skips level 0, but the overwrite's compaction publishes no changelog.
            // Apply only the changes to levels visible to the cache.
            try {
                return reader.withSnapshot(snapshot)
                        .withLevelFilter(level -> level > 0)
                        .readChanges();
            } finally {
                reader.withLevelFilter(Filter.alwaysTrue());
            }
        }

        @Nullable
        private ManifestEntry findLevelZero(
                Snapshot snapshot, FileKind kind, @Nullable ManifestEntry input) {
            for (ManifestFileMeta manifest :
                    snapshotReader
                            .manifestsReader()
                            .read(snapshot, ScanMode.DELTA)
                            .filteredManifests) {
                if ((kind == FileKind.DELETE && manifest.numDeletedFiles() == 0)
                        || (kind == FileKind.ADD && manifest.numAddedFiles() == 0)
                        || (manifest.minLevel() != null && manifest.minLevel() > 0)) {
                    continue;
                }
                for (ManifestEntry entry : snapshotReader.readManifest(manifest)) {
                    if (entry.kind() == kind
                            && entry.level() == 0
                            && (scanPartitions == null
                                    || scanPartitions.contains(entry.partition()))
                            && (input == null || entry.identifier().equals(input.identifier()))) {
                        return entry;
                    }
                }
            }
            return null;
        }
    }

    @Override
    protected BoundedChecker createBoundedChecker() {
        return BoundedChecker.neverEnd(); // dim table should never end
    }
}
