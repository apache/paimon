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
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.utils.DataEvolutionUtils;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TagManager;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;

import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkState;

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
        SnapshotManager snapshots = table.snapshotManager();
        Long earliest = snapshots.earliestSnapshotId();
        if (earliest == null) {
            return 0;
        }
        long removed = 0;
        TagManager tags = table.tagManager();
        SortedMap<Snapshot, List<String>> groups = tags.tags();
        Set<String> retained = Collections.emptySet();
        for (Map.Entry<Snapshot, List<String>> group : groups.entrySet()) {
            Snapshot snapshot = group.getKey();
            // Cleanup groups tags by snapshot ID. Never publish different manifests for aliases.
            if (snapshot.id() >= earliest
                    || group.getValue().size() != 1
                    || (tagName != null && !group.getValue().contains(tagName))
                    || snapshots.snapshotExists(snapshot.id())) {
                continue;
            }
            if (snapshot.id() > groups.firstKey().id() && retained.isEmpty()) {
                retained = retainedFiles(snapshots.snapshot(earliest));
            }
            removed += repack(snapshot, tags.tagPath(group.getValue().get(0)), dryRun, retained);
        }
        return removed;
    }

    // Expiration checks only the nearest preceding tag. Breaking a chain of shared references
    // between an older tag and the first retained snapshot could let expiration delete live files.
    private Set<String> retainedFiles(Snapshot snapshot) {
        Set<String> names = new HashSet<>();
        List<ManifestFileMeta> data = lists.readDataManifests(snapshot);
        FileEntry.readManifestEntries(manifests, data, null)
                .forEach(entry -> names.add(entry.fileName()));
        return names;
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
        Set<FileEntry.Identifier> obsolete = obsoleteFiles(active.values());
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
        // Keep the original creation time, retention and all other tag metadata unchanged.
        ObjectNode tag =
                JsonSerdeUtil.fromJson(table.fileIO().readFileUtf8(path), ObjectNode.class);
        tag.put("baseManifestList", list.getLeft());
        tag.put("baseManifestListSize", list.getRight());
        table.fileIO().overwriteFileUtf8(path, JsonSerdeUtil.toJson(tag));
        return obsolete.size();
    }

    private static Set<FileEntry.Identifier> obsoleteFiles(Iterable<ManifestEntry> entries) {
        Map<List<?>, List<ManifestEntry>> ranges = new HashMap<>();
        for (ManifestEntry entry : entries) {
            checkState(entry.kind() == FileKind.ADD, "Unmatched delete for %s", entry.fileName());
            if (entry.firstRowId() != null
                    && !isBlobFile(entry.fileName())
                    && !isVectorStoreFile(entry.fileName())) {
                ranges.computeIfAbsent(
                                Arrays.asList(
                                        entry.partition(),
                                        entry.bucket(),
                                        entry.firstRowId(),
                                        entry.rowCount()),
                                ignored -> new ArrayList<>())
                        .add(entry);
            }
        }
        Set<FileEntry.Identifier> obsolete = new HashSet<>();
        for (List<ManifestEntry> range : ranges.values()) {
            if (range.size() < 2) {
                continue;
            }
            ManifestEntry anchor =
                    DataEvolutionUtils.retrieveAnchorFile(range, ManifestEntry::file);
            range.sort(
                    (a, b) ->
                            Long.compare(
                                    b.file().maxSequenceNumber(), a.file().maxSequenceNumber()));
            Map<List<?>, Long> newest = new HashMap<>();
            for (ManifestEntry entry : range) {
                DataFileMeta file = entry.file();
                // Only exact projections from ordinary partial writes can replace each other.
                if (!file.fileName().endsWith(".parquet")
                        || file.fileSource().orElse(null) != FileSource.APPEND
                        || file.writeCols() == null
                        || file.writeCols().isEmpty()
                        || file.writeColsSequences() != null
                        || !file.extraFiles().isEmpty()
                        || file.externalPath().isPresent()) {
                    continue;
                }
                Long seq =
                        newest.putIfAbsent(
                                Arrays.asList(file.schemaId(), file.writeCols()),
                                file.maxSequenceNumber());
                if (entry != anchor && seq != null && seq > file.maxSequenceNumber()) {
                    obsolete.add(entry.identifier());
                }
            }
        }
        return obsolete;
    }
}
