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

package org.apache.paimon.index.pkvector;

import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourceFile;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourceMeta;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourcePolicy;
import org.apache.paimon.io.DataFileMeta;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Immutable primary-key vector-index state derived from one bucket's active payload metadata. */
public final class PkVectorBucketIndexState {

    private final int vectorFieldId;
    private final String indexType;
    private final List<IndexFileMeta> annSegments;
    private final List<IndexFileMeta> staleSegments;
    private final Map<String, IndexFileMeta> sourceFileToAnnSegment;

    public static PkVectorBucketIndexState fromActiveDataFiles(
            int vectorFieldId,
            String indexType,
            List<DataFileMeta> activeDataFiles,
            List<IndexFileMeta> activePayloads) {
        return fromActiveDataFiles(
                vectorFieldId, indexType, activeDataFiles, activePayloads, false);
    }

    public static PkVectorBucketIndexState fromActiveDataFiles(
            int vectorFieldId,
            String indexType,
            List<DataFileMeta> activeDataFiles,
            List<IndexFileMeta> activePayloads,
            boolean allowPrunedSources) {
        Map<Integer, List<PrimaryKeyIndexSourceFile>> sourcesByLevel = new TreeMap<>();
        Map<String, Integer> activeLevelByFile =
                allowPrunedSources ? new HashMap<>(activeDataFiles.size()) : Collections.emptyMap();
        for (DataFileMeta dataFile : activeDataFiles) {
            if (allowPrunedSources) {
                activeLevelByFile.put(dataFile.fileName(), dataFile.level());
            }
            if (PrimaryKeyIndexSourcePolicy.shouldRead(dataFile)) {
                sourcesByLevel
                        .computeIfAbsent(dataFile.level(), ignored -> new ArrayList<>())
                        .add(
                                new PrimaryKeyIndexSourceFile(
                                        dataFile.fileName(), dataFile.rowCount()));
            }
        }
        for (List<PrimaryKeyIndexSourceFile> sources : sourcesByLevel.values()) {
            sources.sort(Comparator.comparing(PrimaryKeyIndexSourceFile::fileName));
        }

        Map<Integer, List<SelectedSegment>> segmentsByLevel = new TreeMap<>();
        List<IndexFileMeta> stale = new ArrayList<>();
        for (IndexFileMeta segment : activePayloads) {
            try {
                PkVectorBucketIndexState singleton =
                        new PkVectorBucketIndexState(
                                vectorFieldId, indexType, Collections.singletonList(segment));
                PrimaryKeyIndexSourceMeta sourceMeta =
                        PrimaryKeyIndexSourceMeta.fromIndexFile(segment);
                int dataLevel = sourceMeta.dataLevel();
                List<PrimaryKeyIndexSourceFile> desired = sourcesByLevel.get(dataLevel);
                if (singleton.annSegments().size() != 1 || desired == null || desired.isEmpty()) {
                    stale.add(segment);
                    continue;
                }
                boolean exactMatch = desired.equals(sourceMeta.sourceFiles());
                boolean subsetMatch =
                        !exactMatch
                                && allowPrunedSources
                                && !hasActiveFileInOtherLevel(
                                        sourceMeta.sourceFiles(), dataLevel, activeLevelByFile)
                                && containsAll(sourceMeta.sourceFiles(), desired);
                if (!exactMatch && !subsetMatch) {
                    stale.add(segment);
                } else {
                    segmentsByLevel
                            .computeIfAbsent(dataLevel, ignored -> new ArrayList<>())
                            .add(new SelectedSegment(segment, sourceMeta, exactMatch));
                }
            } catch (RuntimeException ignored) {
                stale.add(segment);
            }
        }

        List<SelectedSegment> selected = new ArrayList<>(segmentsByLevel.size());
        boolean hasSubsetSelected = false;
        for (List<SelectedSegment> levelSegments : segmentsByLevel.values()) {
            SelectedSegment winner =
                    levelSegments.size() == 1
                            ? levelSegments.get(0)
                            : (allowPrunedSources ? uniqueExactWinner(levelSegments) : null);
            if (winner != null) {
                selected.add(winner);
                if (!winner.exactMatch) {
                    hasSubsetSelected = true;
                }
            }
            for (SelectedSegment candidate : levelSegments) {
                if (candidate != winner) {
                    stale.add(candidate.segment);
                }
            }
        }

        List<IndexFileMeta> current;
        if (hasSubsetSelected) {
            current = resolveCrossLevelOverlaps(selected, stale);
        } else {
            current = new ArrayList<>(selected.size());
            for (SelectedSegment candidate : selected) {
                current.add(candidate.segment);
            }
        }
        PkVectorBucketIndexState state =
                new PkVectorBucketIndexState(vectorFieldId, indexType, current);
        return new PkVectorBucketIndexState(
                vectorFieldId, indexType, state.annSegments, stale, state.sourceFileToAnnSegment);
    }

    @Nullable
    private static SelectedSegment uniqueExactWinner(List<SelectedSegment> candidates) {
        SelectedSegment winner = null;
        for (SelectedSegment candidate : candidates) {
            if (!candidate.exactMatch) {
                continue;
            }
            if (winner != null) {
                return null;
            }
            winner = candidate;
        }
        return winner;
    }

    private static boolean hasActiveFileInOtherLevel(
            List<PrimaryKeyIndexSourceFile> sourceFiles,
            int dataLevel,
            Map<String, Integer> activeLevelByFile) {
        for (PrimaryKeyIndexSourceFile sourceFile : sourceFiles) {
            Integer activeLevel = activeLevelByFile.get(sourceFile.fileName());
            if (activeLevel != null && activeLevel != dataLevel) {
                return true;
            }
        }
        return false;
    }

    private static List<IndexFileMeta> resolveCrossLevelOverlaps(
            List<SelectedSegment> selected, List<IndexFileMeta> stale) {
        Map<String, List<SelectedSegment>> selectedBySourceFile = new LinkedHashMap<>();
        for (SelectedSegment candidate : selected) {
            for (PrimaryKeyIndexSourceFile sourceFile : candidate.sourceMeta.sourceFiles()) {
                selectedBySourceFile
                        .computeIfAbsent(sourceFile.fileName(), ignored -> new ArrayList<>())
                        .add(candidate);
            }
        }
        Set<SelectedSegment> conflicted = Collections.newSetFromMap(new IdentityHashMap<>());
        for (List<SelectedSegment> group : selectedBySourceFile.values()) {
            if (group.size() <= 1) {
                continue;
            }
            SelectedSegment winner = uniqueExactWinner(group);
            for (SelectedSegment candidate : group) {
                if (candidate != winner) {
                    conflicted.add(candidate);
                }
            }
        }
        List<IndexFileMeta> current = new ArrayList<>(selected.size());
        for (SelectedSegment candidate : selected) {
            if (conflicted.contains(candidate)) {
                stale.add(candidate.segment);
            } else {
                current.add(candidate.segment);
            }
        }
        return current;
    }

    private static final class SelectedSegment {

        private final IndexFileMeta segment;
        private final PrimaryKeyIndexSourceMeta sourceMeta;
        private final boolean exactMatch;

        private SelectedSegment(
                IndexFileMeta segment, PrimaryKeyIndexSourceMeta sourceMeta, boolean exactMatch) {
            this.segment = segment;
            this.sourceMeta = sourceMeta;
            this.exactMatch = exactMatch;
        }
    }

    private static boolean containsAll(
            List<PrimaryKeyIndexSourceFile> sourceFiles, List<PrimaryKeyIndexSourceFile> desired) {
        if (sourceFiles.size() <= desired.size()) {
            return false;
        }
        int desiredIndex = 0;
        for (int i = 0; i < sourceFiles.size(); i++) {
            PrimaryKeyIndexSourceFile source = sourceFiles.get(i);
            if (i > 0 && sourceFiles.get(i - 1).fileName().compareTo(source.fileName()) >= 0) {
                return false;
            }
            if (desiredIndex < desired.size() && desired.get(desiredIndex).equals(source)) {
                desiredIndex++;
            }
        }
        return desiredIndex == desired.size();
    }

    public PkVectorBucketIndexState(
            int vectorFieldId, String indexType, List<IndexFileMeta> activePayloads) {
        this.vectorFieldId = vectorFieldId;
        this.indexType = indexType;

        Map<String, IndexFileMeta> payloadsByName = new LinkedHashMap<>();
        Map<String, IndexFileMeta> annBySource = new LinkedHashMap<>();
        for (IndexFileMeta payload : activePayloads) {
            checkArgument(
                    payloadsByName.put(payload.fileName(), payload) == null,
                    "Active vector payload %s appears more than once in the index manifest.",
                    payload.fileName());
            PrimaryKeyIndexSourceMeta sourceMeta = validatedSourceMeta(payload);
            for (PrimaryKeyIndexSourceFile sourceFile : sourceMeta.sourceFiles()) {
                IndexFileMeta previous = annBySource.put(sourceFile.fileName(), payload);
                checkArgument(
                        previous == null,
                        "Source data file %s is covered by both ANN segments %s and %s.",
                        sourceFile.fileName(),
                        previous == null ? "" : previous.fileName(),
                        payload.fileName());
            }
        }

        this.annSegments = Collections.unmodifiableList(new java.util.ArrayList<>(activePayloads));
        this.staleSegments = Collections.emptyList();
        this.sourceFileToAnnSegment = Collections.unmodifiableMap(annBySource);
    }

    private PkVectorBucketIndexState(
            int vectorFieldId,
            String indexType,
            List<IndexFileMeta> annSegments,
            List<IndexFileMeta> staleSegments,
            Map<String, IndexFileMeta> sourceFileToAnnSegment) {
        this.vectorFieldId = vectorFieldId;
        this.indexType = indexType;
        this.annSegments = Collections.unmodifiableList(new ArrayList<>(annSegments));
        this.staleSegments = Collections.unmodifiableList(new ArrayList<>(staleSegments));
        this.sourceFileToAnnSegment =
                Collections.unmodifiableMap(new LinkedHashMap<>(sourceFileToAnnSegment));
    }

    public int vectorFieldId() {
        return vectorFieldId;
    }

    public String indexType() {
        return indexType;
    }

    public List<IndexFileMeta> annSegments() {
        return annSegments;
    }

    public List<IndexFileMeta> staleSegments() {
        return staleSegments;
    }

    public Map<String, IndexFileMeta> sourceFileToAnnSegment() {
        return sourceFileToAnnSegment;
    }

    private PrimaryKeyIndexSourceMeta validatedSourceMeta(IndexFileMeta payload) {
        validateIdentity(payload);
        return PrimaryKeyIndexSourceMeta.fromIndexFile(payload);
    }

    private void validateIdentity(IndexFileMeta payload) {
        checkArgument(
                indexType.equals(payload.indexType()),
                "Vector payload %s has a different index type.",
                payload.fileName());
        checkArgument(
                payload.globalIndexMeta() != null
                        && vectorFieldId == payload.globalIndexMeta().indexFieldId(),
                "Vector payload %s has a different vector field.",
                payload.fileName());
    }
}
