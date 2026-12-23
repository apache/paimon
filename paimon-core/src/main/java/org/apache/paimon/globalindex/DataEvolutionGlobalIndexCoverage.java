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

package org.apache.paimon.globalindex;

import org.apache.paimon.CoreOptions.GlobalIndexSearchMode;
import org.apache.paimon.Snapshot;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.predicate.PredicateVisitor.collectFieldIds;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/** Row ranges covered and not covered by global index files on data-evolution tables. */
public class DataEvolutionGlobalIndexCoverage {

    private final FileStoreTable table;
    @Nullable private final Snapshot snapshot;
    @Nullable private final PartitionPredicate partitionFilter;
    private final GlobalIndexSearchMode searchMode;
    private final Map<Integer, List<Range>> coverageByField;

    public DataEvolutionGlobalIndexCoverage(
            FileStoreTable table,
            @Nullable Snapshot snapshot,
            @Nullable PartitionPredicate partitionFilter,
            Collection<IndexFileMeta> indexFiles,
            GlobalIndexSearchMode searchMode) {
        this(
                table,
                snapshot,
                partitionFilter,
                indexFiles,
                searchMode,
                new DataEvolutionIndexSchema(table));
    }

    public DataEvolutionGlobalIndexCoverage(
            FileStoreTable table,
            @Nullable Snapshot snapshot,
            @Nullable PartitionPredicate partitionFilter,
            Collection<IndexFileMeta> indexFiles,
            GlobalIndexSearchMode searchMode,
            DataEvolutionIndexSchema schema) {
        this.table = table;
        this.snapshot = snapshot;
        this.partitionFilter = partitionFilter;
        this.searchMode = checkNotNull(searchMode);
        this.coverageByField = new HashMap<>();
        for (IndexFileMeta indexFile : indexFiles) {
            GlobalIndexMeta meta = checkNotNull(indexFile.globalIndexMeta());
            // Single-field coverage belongs to single-field index definitions. Multi-field
            // query paths supply their actual coverage explicitly.
            if ((meta.extraFieldIds() != null && meta.extraFieldIds().length > 0)
                    || !schema.supportsColumnFilter(indexFile)) {
                continue;
            }
            addCoverage(meta.indexFieldId(), meta.rowRange());
        }
        coverageByField.replaceAll((k, v) -> Range.sortAndMergeOverlap(v, true));
    }

    public List<Range> unindexedRanges(RowType rowType, @Nullable Predicate predicate) {
        return unindexedRanges(collectFieldIds(rowType, predicate), null);
    }

    public List<Range> unindexedRanges(int fieldId) {
        return unindexedRanges(Collections.singleton(fieldId), null);
    }

    public List<Range> unindexedRanges(
            Collection<Integer> fieldIds, @Nullable List<Range> plannedDataRanges) {
        return unindexedRangesFromCoverage(indexedRanges(fieldIds), plannedDataRanges);
    }

    public List<Range> unindexedRangesFromCoverage(
            List<Range> indexedRanges, @Nullable List<Range> plannedDataRanges) {
        if (searchMode == GlobalIndexSearchMode.FAST) {
            return Collections.emptyList();
        }
        if (snapshot == null || snapshot.nextRowId() == null || snapshot.nextRowId() <= 0) {
            return Collections.emptyList();
        }

        List<Range> dataRanges;
        if (searchMode == GlobalIndexSearchMode.DETAIL) {
            dataRanges = plannedDataRanges == null ? dataRangesByDataFiles() : plannedDataRanges;
        } else {
            dataRanges = Collections.singletonList(new Range(0, snapshot.nextRowId() - 1));
        }

        List<Range> predicateIndexedRanges = Range.sortAndMergeOverlap(indexedRanges, true);
        List<Range> sortedDataRanges = Range.sortAndMergeOverlap(dataRanges, true);
        return excludeSorted(sortedDataRanges, predicateIndexedRanges);
    }

    static List<Range> excludeSorted(
            List<Range> sortedDataRanges, List<Range> sortedExcludedRanges) {
        if (sortedDataRanges.isEmpty()) {
            return Collections.emptyList();
        }
        if (sortedExcludedRanges.isEmpty()) {
            return sortedDataRanges;
        }

        List<Range> result = new ArrayList<>();
        int j = 0;
        for (Range data : sortedDataRanges) {
            long current = data.from;
            boolean exhausted = false;
            while (j < sortedExcludedRanges.size()) {
                Range excluded = sortedExcludedRanges.get(j);
                if (excluded.to < current) {
                    j++;
                    continue;
                }
                if (excluded.from > data.to) {
                    break;
                }
                if (current < excluded.from) {
                    result.add(new Range(current, excluded.from - 1));
                }
                if (excluded.to >= data.to) {
                    exhausted = true;
                    break;
                }
                current = excluded.to + 1;
                j++;
            }
            if (!exhausted && current <= data.to) {
                result.add(new Range(current, data.to));
            }
        }
        return result;
    }

    private void addCoverage(int fieldId, Range range) {
        coverageByField.computeIfAbsent(fieldId, k -> new ArrayList<>()).add(range);
    }

    private List<Range> indexedRanges(Collection<Integer> fieldIds) {
        List<Range> ranges = null;
        for (Integer fieldId : fieldIds) {
            List<Range> fieldRanges = coverageByField.get(fieldId);
            if (fieldRanges == null || fieldRanges.isEmpty()) {
                return Collections.emptyList();
            }
            ranges = ranges == null ? fieldRanges : Range.and(ranges, fieldRanges);
        }
        return ranges == null ? Collections.emptyList() : ranges;
    }

    private List<Range> dataRangesByDataFiles() {
        SnapshotReader snapshotReader =
                table.newSnapshotReader()
                        .withPartitionFilter(partitionFilter)
                        .withMode(ScanMode.ALL)
                        .withSnapshot(snapshot);
        List<Range> dataRanges = new ArrayList<>();
        for (Split split : snapshotReader.read().splits()) {
            if (!(split instanceof DataSplit)) {
                continue;
            }
            for (DataFileMeta file : ((DataSplit) split).dataFiles()) {
                if (file.firstRowId() != null) {
                    dataRanges.add(file.nonNullRowIdRange());
                }
            }
        }
        return dataRanges;
    }
}
