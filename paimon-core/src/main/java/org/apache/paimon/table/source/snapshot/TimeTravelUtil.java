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

package org.apache.paimon.table.source.snapshot;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.OutOfRangeException;
import org.apache.paimon.utils.ChangelogManager;
import org.apache.paimon.utils.FunctionWithException;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TagManager;

import org.apache.paimon.shade.guava30.com.google.common.math.IntMath;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.paimon.CoreOptions.SCAN_SNAPSHOT_ID;
import static org.apache.paimon.CoreOptions.SCAN_TAG_NAME;
import static org.apache.paimon.CoreOptions.SCAN_TIMESTAMP;
import static org.apache.paimon.CoreOptions.SCAN_TIMESTAMP_MILLIS;
import static org.apache.paimon.CoreOptions.SCAN_VERSION;
import static org.apache.paimon.CoreOptions.SCAN_WATERMARK;
import static org.apache.paimon.CoreOptions.TIME_TRAVEL_KEYS;
import static org.apache.paimon.CoreOptions.TIME_TRAVEL_OPTIONS;
import static org.apache.paimon.utils.DateTimeUtils.parseTimestampData;
import static org.apache.paimon.utils.FileUtils.listVersionedFiles;
import static org.apache.paimon.utils.SnapshotManager.retryEarliestSnapshot;

/** The util class of resolve snapshot from scan params for time travel. */
public class TimeTravelUtil {

    private static final String WATERMARK_PREFIX = "watermark-";

    @Nullable
    public static Snapshot tryTravelOrLatest(FileStoreTable table) {
        return tryTravelToSnapshot(table).orElseGet(() -> table.latestSnapshot().orElse(null));
    }

    public static Optional<Snapshot> tryTravelToSnapshot(FileStoreTable table) {
        Options options = table.coreOptions().toConfiguration();
        if (options.contains(SCAN_VERSION)) {
            options = new Options(options.toMap());
        }
        return tryTravelToSnapshot(options, table.snapshotManager(), table.tagManager());
    }

    public static Optional<Snapshot> tryTravelToSnapshot(
            Options options, SnapshotManager snapshotManager, TagManager tagManager) {
        adaptScanVersion(options, tagManager);

        String key = null;
        for (ConfigOption<?> option : TIME_TRAVEL_OPTIONS) {
            if (options.contains(option)) {
                if (key != null) {
                    throw new IllegalArgumentException(
                            "Only one of the following parameters may be set : "
                                    + TIME_TRAVEL_OPTIONS.stream()
                                            .map(ConfigOption::key)
                                            .collect(Collectors.toList()));
                }
                key = option.key();
            }
        }

        if (key == null) {
            return Optional.empty();
        }

        CoreOptions coreOptions = new CoreOptions(options);
        Snapshot snapshot;
        if (key.equals(SCAN_SNAPSHOT_ID.key())) {
            snapshot =
                    new StaticFromSnapshotStartingScanner(
                                    snapshotManager, coreOptions.scanSnapshotId())
                            .getSnapshot();
        } else if (key.equals(SCAN_WATERMARK.key())) {
            snapshot =
                    new StaticFromWatermarkStartingScanner(
                                    snapshotManager, coreOptions.scanWatermark())
                            .getSnapshot();
        } else if (key.equals(SCAN_TIMESTAMP.key())) {
            snapshot =
                    new StaticFromTimestampStartingScanner(
                                    snapshotManager,
                                    parseTimestampData(
                                                    coreOptions.scanTimestamp(),
                                                    3,
                                                    TimeZone.getDefault())
                                            .getMillisecond())
                            .getSnapshot();
        } else if (key.equals(SCAN_TIMESTAMP_MILLIS.key())) {
            snapshot =
                    new StaticFromTimestampStartingScanner(
                                    snapshotManager, coreOptions.scanTimestampMills())
                            .getSnapshot();
        } else if (key.equals(SCAN_TAG_NAME.key())) {
            snapshot =
                    new StaticFromTagStartingScanner(snapshotManager, coreOptions.scanTagName())
                            .getSnapshot();
        } else {
            throw new UnsupportedOperationException("Unsupported time travel mode: " + key);
        }
        return Optional.of(snapshot);
    }

    public static boolean hasTimeTravelOptions(Options options) {
        for (String key : TIME_TRAVEL_KEYS) {
            if (options.containsKey(key)) {
                return true;
            }
        }
        return false;
    }

    /** Dynamic overrides to pin an existing read to one snapshot. */
    public static Map<String, String> snapshotOptions(long snapshotId) {
        Map<String, String> options = new HashMap<>();
        TIME_TRAVEL_KEYS.forEach(key -> options.put(key, null));
        options.put(CoreOptions.SCAN_MODE.key(), CoreOptions.StartupMode.FROM_SNAPSHOT.toString());
        options.put(SCAN_SNAPSHOT_ID.key(), String.valueOf(snapshotId));
        return options;
    }

    /** Replaces scan.version with the corresponding tag, watermark, or snapshot ID in place. */
    public static void adaptScanVersion(Options options, TagManager tagManager) {
        String version = options.remove(SCAN_VERSION.key());
        if (version == null) {
            return;
        }

        if (tagManager.tagExists(version)) {
            options.set(SCAN_TAG_NAME, version);
        } else if (version.startsWith(WATERMARK_PREFIX)) {
            // Keep the raw watermark so a failed schema lookup cannot drop the selector.
            options.set(SCAN_WATERMARK.key(), version.substring(WATERMARK_PREFIX.length()));
        } else if (version.chars().allMatch(Character::isDigit)) {
            options.set(SCAN_SNAPSHOT_ID.key(), version);
        } else {
            // by here, the scan version should be a tag.
            options.set(SCAN_TAG_NAME.key(), version);
            throw new RuntimeException("Cannot find a time travel version for " + version);
        }
    }

    /**
     * Returns the latest snapshot earlier than the timestamp mills. A non-existent snapshot may be
     * returned if all snapshots are equal to or later than the timestamp mills.
     */
    public static @Nullable Long earlierThanTimeMills(
            SnapshotManager snapshotManager,
            ChangelogManager changelogManager,
            long timestampMills,
            boolean startFromChangelog,
            boolean returnNullIfTooEarly) {
        Long latest = snapshotManager.latestSnapshotId();
        if (latest == null) {
            return null;
        }

        Snapshot earliestSnapshot =
                earliestSnapshot(snapshotManager, changelogManager, startFromChangelog, latest);
        if (earliestSnapshot == null) {
            return latest - 1;
        }

        if (earliestSnapshot.timeMillis() > timestampMills) {
            return returnNullIfTooEarly ? null : earliestSnapshot.id() - 1;
        }
        if (earliestSnapshot.timeMillis() == timestampMills) {
            return earliestSnapshot.id() - 1;
        }

        long earliest = earliestSnapshot.id();
        long latestRetainedId = latest;
        while (earliest < latest) {
            long mid = (earliest + latest + 1) / 2;
            Snapshot snapshot;
            if (startFromChangelog) {
                try {
                    snapshot = tryGetChangelogOrSnapshot(snapshotManager, changelogManager, mid);
                } catch (FileNotFoundException e) {
                    // Operation-local retention can leave disjoint ranges of changelogs and
                    // snapshots. Search their actual IDs instead of assuming a continuous range.
                    return earlierThanTimeMillsWithGaps(
                            snapshotManager,
                            changelogManager,
                            timestampMills,
                            earliestSnapshot.id(),
                            latestRetainedId);
                }
            } else {
                snapshot = snapshotManager.snapshot(mid);
            }
            if (snapshot.timeMillis() < timestampMills) {
                earliest = mid;
            } else {
                latest = mid - 1;
            }
        }
        return earliest;
    }

    private static @Nullable Long earlierThanTimeMillsWithGaps(
            SnapshotManager snapshotManager,
            ChangelogManager changelogManager,
            long timestampMills,
            long earliestId,
            long latestId) {
        List<Long> ids;
        try (Stream<Long> snapshots = snapshotManager.snapshotIdStream();
                Stream<Long> changelogs =
                        listVersionedFiles(
                                changelogManager.fileIO(),
                                changelogManager.changelogDirectory(),
                                ChangelogManager.CHANGELOG_PREFIX)) {
            ids =
                    Stream.concat(snapshots, changelogs)
                            .filter(id -> id >= earliestId && id <= latestId)
                            .distinct()
                            .sorted()
                            .collect(Collectors.toList());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to list retained snapshot and changelog IDs", e);
        }
        if (ids.isEmpty()) {
            return null;
        }
        int left = 0;
        int right = ids.size();
        while (left < right) {
            int mid = (left + right) / 2;
            Snapshot snapshot =
                    changelogOrSnapshot(snapshotManager, changelogManager, ids.get(mid));
            if (snapshot.timeMillis() < timestampMills) {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        long previousId = left == 0 ? ids.get(0) - 1 : ids.get(left - 1);
        if (left < ids.size() && ids.get(left) > previousId + 1) {
            // Missing commits may have the same timestamp as the next retained commit.
            // Without their metadata, we cannot safely choose a starting point across the gap.
            throw new OutOfRangeException(
                    String.format(
                            "Cannot determine the starting snapshot for timestamp %d: "
                                    + "snapshot and changelog metadata are missing for IDs %d to %d.",
                            timestampMills, previousId + 1, ids.get(left) - 1));
        }
        return previousId;
    }

    private static @Nullable Snapshot earliestSnapshot(
            SnapshotManager snapshotManager,
            ChangelogManager changelogManager,
            boolean includeChangelog,
            @Nullable Long stopSnapshotId) {
        Long snapshotId = null;
        if (includeChangelog) {
            snapshotId = changelogManager.earliestLongLivedChangelogId();
        }
        if (snapshotId == null) {
            snapshotId = snapshotManager.earliestSnapshotId();
        }
        if (snapshotId == null) {
            return null;
        }

        FunctionWithException<Long, Snapshot, FileNotFoundException> snapshotFunction =
                includeChangelog
                        ? s -> tryGetChangelogOrSnapshot(snapshotManager, changelogManager, s)
                        : snapshotManager::tryGetSnapshot;
        return retryEarliestSnapshot(snapshotId, stopSnapshotId, snapshotFunction);
    }

    private static Snapshot tryGetChangelogOrSnapshot(
            SnapshotManager snapshotManager, ChangelogManager changelogManager, long snapshotId)
            throws FileNotFoundException {
        if (changelogManager.longLivedChangelogExists(snapshotId)) {
            return changelogManager.tryGetChangelog(snapshotId);
        } else {
            return snapshotManager.tryGetSnapshot(snapshotId);
        }
    }

    private static Snapshot changelogOrSnapshot(
            SnapshotManager snapshotManager, ChangelogManager changelogManager, long snapshotId) {
        if (changelogManager.longLivedChangelogExists(snapshotId)) {
            return changelogManager.changelog(snapshotId);
        } else {
            return snapshotManager.snapshot(snapshotId);
        }
    }

    public static void checkRescaleBucketForIncrementalDiffQuery(
            TableSchema schema,
            Snapshot start,
            Map<BinaryRow, Map<Integer, List<ManifestEntry>>> startFiles,
            Snapshot end,
            Map<BinaryRow, Map<Integer, List<ManifestEntry>>> endFiles) {
        rescaledDiffBuckets(schema, start, startFiles, end, endFiles, false);
    }

    /**
     * Returns the common bucket count for each partition that changed its physical bucket count.
     */
    static Map<BinaryRow, Integer> rescaledDiffBuckets(
            TableSchema schema,
            Snapshot start,
            Map<BinaryRow, Map<Integer, List<ManifestEntry>>> startFiles,
            Snapshot end,
            Map<BinaryRow, Map<Integer, List<ManifestEntry>>> endFiles,
            boolean allowRescale) {
        Map<BinaryRow, Integer> rescaled = new HashMap<>();
        if (schema.numBuckets() == -1) {
            return rescaled;
        }

        for (Map.Entry<BinaryRow, Map<Integer, List<ManifestEntry>>> entry :
                startFiles.entrySet()) {
            Map<Integer, List<ManifestEntry>> endPartitionFiles = endFiles.get(entry.getKey());
            if (endPartitionFiles == null) {
                continue;
            }

            Integer startPartitionBucketNumber =
                    realBucketNumbers(
                            entry.getValue().values().stream()
                                    .flatMap(List::stream)
                                    .collect(Collectors.toList()));
            Integer endPartitionBucketNumber =
                    realBucketNumbers(
                            endPartitionFiles.values().stream()
                                    .flatMap(List::stream)
                                    .collect(Collectors.toList()));

            if (startPartitionBucketNumber != null
                    && endPartitionBucketNumber != null
                    && startPartitionBucketNumber.equals(endPartitionBucketNumber)) {
                continue;
            }

            if (allowRescale
                    && startPartitionBucketNumber != null
                    && endPartitionBucketNumber != null
                    && startPartitionBucketNumber > 0
                    && endPartitionBucketNumber > 0
                    && !entry.getValue().containsKey(BucketMode.POSTPONE_BUCKET)
                    && !endPartitionFiles.containsKey(BucketMode.POSTPONE_BUCKET)) {
                // Both physical bucket ids for a key have the same remainder modulo gcd(m, n).
                rescaled.put(
                        entry.getKey(),
                        IntMath.gcd(startPartitionBucketNumber, endPartitionBucketNumber));
                continue;
            }

            throw new InconsistentTagBucketException(
                    start.id(),
                    end.id(),
                    String.format(
                            "The bucket number of two snapshots are different (%s, %s), which is not supported in incremental diff query.",
                            startPartitionBucketNumber, endPartitionBucketNumber));
        }
        return rescaled;
    }

    @Nullable
    private static Integer realBucketNumbers(List<ManifestEntry> entries) {
        Integer totalBuckets = null;
        for (ManifestEntry entry : entries) {
            if (entry.totalBuckets() >= 0) {
                if (totalBuckets != null && totalBuckets != entry.totalBuckets()) {
                    throw new IllegalStateException(
                            "Partition "
                                    + entry.partition()
                                    + " has different totalBuckets "
                                    + totalBuckets
                                    + " and "
                                    + entry.totalBuckets());
                }
                totalBuckets = entry.totalBuckets();
            }
        }
        return totalBuckets;
    }

    /**
     * Exception thrown when the bucket number of two tags are different in incremental tag query.
     */
    public static class InconsistentTagBucketException extends RuntimeException {

        private final long startSnapshotId;
        private final long endSnapshotId;

        public InconsistentTagBucketException(
                long startSnapshotId, long endSnapshotId, String message) {
            super(message);
            this.startSnapshotId = startSnapshotId;
            this.endSnapshotId = endSnapshotId;
        }

        public long startSnapshotId() {
            return startSnapshotId;
        }

        public long endSnapshotId() {
            return endSnapshotId;
        }
    }

    @Nullable
    public static Long scanTimestampMills(Options options) {
        String timestampStr = options.get(SCAN_TIMESTAMP);
        Long timestampMillis = options.get(SCAN_TIMESTAMP_MILLIS);
        if (timestampMillis == null && timestampStr != null) {
            return parseTimestampData(timestampStr, 3, TimeZone.getDefault()).getMillisecond();
        }
        return timestampMillis;
    }
}
