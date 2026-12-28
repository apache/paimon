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

package org.apache.paimon.tag;

import org.apache.paimon.Snapshot;
import org.apache.paimon.fs.Path;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.utils.DataEvolutionUtils;
import org.apache.paimon.utils.FileSystemBranchManager;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TagManager;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Consumer;

import static org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Prunes obsolete column file references from expired Data Evolution snapshots kept by tags. */
public final class TagRepacker {

    private final FileStoreTable table;
    private final ManifestList lists;
    private final ManifestFile manifests;

    public TagRepacker(FileStoreTable table) {
        checkArgument(
                table.coreOptions().dataEvolutionEnabled(),
                "Only Data Evolution tables support repacking tags.");
        checkArgument(
                !TimeTravelUtil.hasTimeTravelOptions(table.coreOptions().toConfiguration()),
                "Repack tags from the branch head.");
        this.table = table;
        this.lists = table.store().manifestListFactory().create();
        this.manifests = table.store().manifestFileFactory().create();
    }

    /** Returns the number of references removed (or removable), not the number of orphan files. */
    public long repack(@Nullable String tagName, boolean dryRun) throws IOException {
        try (Closeable ignored =
                dryRun
                        ? null
                        : FileSystemBranchManager.guardTagOperation(
                                table.fileIO(), table.location(), true)) {
            return repackTags(tagName, dryRun);
        }
    }

    private long repackTags(@Nullable String tagName, boolean dryRun) throws IOException {
        SnapshotManager snapshots = table.snapshotManager();
        Long earliest = snapshots.earliestSnapshotId();
        if (earliest == null) {
            return 0;
        }
        TagManager tags = table.tagManager();
        // Missing metadata must abort planning. The maintenance listing helpers skip missing
        // entries, which could make a shared file appear exclusive to one tag.
        SortedMap<Snapshot, List<String>> groups =
                new TreeMap<>(Comparator.comparingLong(Snapshot::id));
        for (String name : tags.tagNames(ignored -> true)) {
            Snapshot snapshot =
                    Tag.tryFromPath(table.fileIO(), tags.tagPath(name)).trimToSnapshot();
            groups.computeIfAbsent(snapshot, ignored -> new ArrayList<>()).add(name);
        }
        Map<Snapshot, Path> targets = new LinkedHashMap<>();
        for (Map.Entry<Snapshot, List<String>> group : groups.entrySet()) {
            Snapshot snapshot = group.getKey();
            if (snapshot.id() >= earliest) {
                break;
            }
            List<String> names = group.getValue();
            if (names.size() == 1
                    && (tagName == null || names.contains(tagName))
                    && !snapshots.snapshotExists(snapshot.id())) {
                targets.put(snapshot, tags.tagPath(names.get(0)));
            }
        }
        if (targets.isEmpty()) {
            return 0;
        }

        // A later tag can become the source of a new branch after repacking. Keep all
        // shared references, even when every tag could independently drop the file.
        Set<String> shared = sharedFiles(groups.keySet());
        long removed = 0;
        for (Map.Entry<Snapshot, Path> target : targets.entrySet()) {
            removed += repack(target.getKey(), target.getValue(), dryRun, shared);
        }
        return removed;
    }

    private Set<String> sharedFiles(Set<Snapshot> tags) throws IOException {
        Map<String, ManifestFileMeta> unique = new HashMap<>();
        Set<String> sharedManifests = new HashSet<>();
        Consumer<Snapshot> collect =
                snapshot -> {
                    for (ManifestFileMeta meta : lists.readAllManifests(snapshot)) {
                        if (unique.putIfAbsent(meta.fileName(), meta) != null) {
                            sharedManifests.add(meta.fileName());
                        }
                    }
                };
        tags.forEach(collect);
        Set<String> branches = new HashSet<>(table.branchManager().branches());
        branches.add(DEFAULT_MAIN_BRANCH);
        for (String branch : branches) {
            FileStoreTable source = table.switchToBranch(branch);
            if (!branch.equals(table.snapshotManager().branch())) {
                for (Path path : source.tagManager().tagPaths(ignored -> true)) {
                    collect.accept(Tag.tryFromPath(source.fileIO(), path));
                }
            }
            for (Path path : source.snapshotManager().snapshotPaths(ignored -> true)) {
                collect.accept(SnapshotManager.tryFromPath(source.fileIO(), path));
            }
            source.changelogManager().changelogs().forEachRemaining(collect);
        }

        // Different manifests can reference the same physical file after manifest compaction.
        // Count raw entries, including those cancelled by a later DELETE.
        Set<String> seen = new HashSet<>();
        Set<String> shared = new HashSet<>();
        for (ManifestFileMeta meta : unique.values()) {
            boolean reused = sharedManifests.contains(meta.fileName());
            for (ManifestEntry entry : manifests.read(meta.fileName(), meta.fileSize())) {
                if (reused || !seen.add(entry.fileName())) {
                    shared.add(entry.fileName());
                }
            }
        }
        return shared;
    }

    private long repack(Snapshot snapshot, Path path, boolean dryRun, Set<String> retained)
            throws IOException {
        List<ManifestFileMeta> base =
                lists.read(snapshot.baseManifestList(), snapshot.baseManifestListSize());
        Map<FileEntry.Identifier, ManifestEntry> active = new HashMap<>();
        FileEntry.mergeEntries(FileEntry.readManifestEntries(manifests, base, null), active);
        // Delta entries affect visibility but must remain intact for incremental reads.
        List<ManifestEntry> delta = new ArrayList<>();
        FileEntry.readManifestEntries(manifests, lists.readDeltaManifests(snapshot), null)
                .forEach(delta::add);
        FileEntry.mergeEntries(delta, active);
        Set<FileEntry.Identifier> obsolete =
                DataEvolutionUtils.obsoleteColumnFiles(active.values());
        delta.forEach(entry -> obsolete.remove(entry.identifier()));
        obsolete.removeIf(id -> retained.contains(id.fileName));
        if (dryRun || obsolete.isEmpty()) {
            return obsolete.size();
        }

        List<ManifestFileMeta> rewritten = new ArrayList<>();
        for (ManifestFileMeta meta : base) {
            List<ManifestEntry> entries =
                    new ArrayList<>(manifests.read(meta.fileName(), meta.fileSize()));
            if (!entries.removeIf(e -> obsolete.contains(e.identifier()))) {
                rewritten.add(meta);
            } else if (!entries.isEmpty()) {
                rewritten.addAll(manifests.write(entries));
            }
        }
        Pair<String, Long> list = lists.write(rewritten);
        ObjectNode tag =
                JsonSerdeUtil.fromJson(table.fileIO().readFileUtf8(path), ObjectNode.class);
        long removedRows =
                obsolete.stream().map(active::get).mapToLong(ManifestEntry::rowCount).sum();
        tag.put("totalRecordCount", snapshot.totalRecordCount() - removedRows);
        tag.put("baseManifestList", list.getLeft());
        tag.put("baseManifestListSize", list.getRight());
        table.fileIO().overwriteFileUtf8(path, JsonSerdeUtil.toJson(tag));
        return obsolete.size();
    }
}
