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

package org.apache.paimon.table.source;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobRef;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.globalindex.DataEvolutionBatchScan;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataInputView;
import org.apache.paimon.io.DataOutputView;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.utils.RowRangeIndex;

import org.apache.paimon.shade.guava30.com.google.common.io.ByteStreams;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.IntStream;

import static org.apache.paimon.utils.Preconditions.checkState;

/** End-snapshot candidates with the matching start-snapshot files for worker-side comparison. */
public final class RowDiffSplit extends IndexedSplit {
    private static final long serialVersionUID = 1L;
    private final List<Split> before;
    private final long schemaId;
    private final int[] projection;

    RowDiffSplit(IndexedSplit end, List<Split> before, long schemaId, int[] projection) {
        super(end.dataSplit(), end.rowRanges(), null);
        this.before = before;
        this.schemaId = schemaId;
        this.projection = projection;
    }

    @Override
    public boolean equals(Object other) {
        if (!super.equals(other)) {
            return false;
        }
        RowDiffSplit that = (RowDiffSplit) other;
        return schemaId == that.schemaId
                && Arrays.equals(projection, that.projection)
                && before.equals(that.before);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), before, schemaId, Arrays.hashCode(projection));
    }

    @Override
    public OptionalLong mergedRowCount() {
        // Candidate counts are not exact until the two versions have been compared.
        return OptionalLong.empty();
    }

    private static TableScan.Plan scan(
            FileStoreTable table, Snapshot snapshot, List<Range> ranges) {
        RowRangeIndex index = RowRangeIndex.create(ranges);
        List<Split> splits =
                table.newSnapshotReader()
                        .withMode(ScanMode.ALL)
                        .withSnapshot(snapshot)
                        .withRowRangeIndex(index)
                        .read()
                        .splits();
        return DataEvolutionBatchScan.wrapToIndexSplits(splits, index, null);
    }

    // The planner rejects schema changes inside the interval. Later DDL must not change
    // which columns are compared, even if the output projection no longer includes them.
    private static FileStoreTable comparisonTable(FileStoreTable table, long schemaId) {
        return table.schema().id() == schemaId ? table : table.copyWithHistoricalSchema(schemaId);
    }

    /** Pair each end split with the overlapping start files for comparison. */
    public static TableScan.Plan attach(
            FileStoreTable table,
            Snapshot start,
            List<Range> candidates,
            Set<Integer> fields,
            TableScan.Plan end) {
        if (fields.isEmpty() || end.splits().isEmpty()) {
            return end;
        }
        checkState(
                !table.coreOptions().queryAuthEnabled(),
                "Row diff cannot compare masked columns with query authorization.");
        table = comparisonTable(table, start.schemaId());
        RowType type = table.rowType();
        int[] projection =
                IntStream.range(0, type.getFieldCount())
                        .filter(i -> fields.contains(type.getFields().get(i).id()))
                        .toArray();
        // Compaction can change file boundaries. Match intervals by row ID, not by file name.
        NavigableMap<Range, DataSplit> starts =
                new TreeMap<>(Comparator.comparingLong(range -> range.from));
        for (Split split : scan(table, start, candidates).splits()) {
            IndexedSplit indexed = (IndexedSplit) split;
            for (Range r : indexed.rowRanges()) {
                starts.put(r, indexed.dataSplit());
            }
        }
        List<Split> result = new ArrayList<>();
        for (Split split : end.splits()) {
            IndexedSplit indexed = (IndexedSplit) split;
            List<Split> before = matchingSplits(starts, indexed.rowRanges());
            result.add(
                    before.isEmpty()
                            ? indexed
                            : new RowDiffSplit(indexed, before, start.schemaId(), projection));
        }
        return () -> result;
    }

    private static List<Split> matchingSplits(
            NavigableMap<Range, DataSplit> starts, List<Range> ranges) {
        List<Split> before = new ArrayList<>();
        DataSplit current = null;
        List<Range> overlaps = new ArrayList<>();
        for (Range range : ranges) {
            Map.Entry<Range, DataSplit> entry = starts.floorEntry(range);
            if (entry == null) {
                entry = starts.firstEntry();
            }
            while (entry != null && entry.getKey().from <= range.to) {
                Range overlap = Range.intersection(entry.getKey(), range);
                if (overlap != null) {
                    // Group consecutive matches only. The merge reader needs row-ID order.
                    if (current != null && current != entry.getValue()) {
                        before.add(restrict(current, overlaps));
                        overlaps = new ArrayList<>();
                    }
                    current = entry.getValue();
                    overlaps.add(overlap);
                }
                entry = starts.higherEntry(entry.getKey());
            }
        }
        if (current != null) {
            before.add(restrict(current, overlaps));
        }
        return before;
    }

    private static IndexedSplit restrict(DataSplit split, List<Range> ranges) {
        RowRangeIndex index = RowRangeIndex.create(ranges);
        DataSplit data =
                split.filterDataFile(
                                file -> {
                                    Range range = file.nonNullRowIdRange();
                                    return index.intersects(range.from, range.to);
                                })
                        .get();
        return new IndexedSplit(data, ranges, null);
    }

    static List<Range> changedRanges(
            FileStoreTable table,
            Snapshot start,
            Snapshot end,
            List<Range> candidates,
            Set<Integer> fields) {
        checkState(
                !table.coreOptions().queryAuthEnabled(),
                "Cannot expose raw changed row IDs with query authorization.");
        table = comparisonTable(table, end.schemaId());
        RoaringNavigableMap64 changed =
                GlobalIndexLiveRowFilter.snapshotRows(table, start, null, candidates);
        changed.or(GlobalIndexLiveRowFilter.snapshotRows(table, end, null, candidates));
        if (!fields.isEmpty()) {
            for (Split split :
                    attach(table, start, candidates, fields, scan(table, end, candidates))
                            .splits()) {
                if (split instanceof RowDiffSplit) {
                    changed.andNot(((RowDiffSplit) split).unchanged(table));
                }
            }
        }
        return Range.and(candidates, changed.toRangeList());
    }

    IndexedSplit refine(FileStoreTable table) {
        RoaringNavigableMap64 keep = new RoaringNavigableMap64();
        rowRanges().forEach(keep::addRange);
        keep.andNot(unchanged(comparisonTable(table, schemaId)));
        return new IndexedSplit(dataSplit(), keep.toRangeList(), null);
    }

    private RoaringNavigableMap64 unchanged(FileStoreTable table) {
        RowType readType = SpecialFields.rowTypeWithRowId(table.rowType().project(projection));
        int id = readType.getFieldCount() - 1;
        RoaringNavigableMap64 same = new RoaringNavigableMap64();
        // The streams can differ due to inserts and deletion vectors. Compare only matching IDs.
        try (CloseableIterator<InternalRow> left =
                        table.newRead()
                                .withReadType(readType)
                                .createReader(before)
                                .toCloseableIterator();
                CloseableIterator<InternalRow> right =
                        table.newRead()
                                .withReadType(readType)
                                .createReader(new IndexedSplit(dataSplit(), rowRanges(), null))
                                .toCloseableIterator()) {
            InternalRow old = left.hasNext() ? left.next() : null;
            while (old != null && right.hasNext()) {
                InternalRow row = right.next();
                long rowId = row.getLong(id);
                while (old != null && old.getLong(id) < rowId) {
                    old = left.hasNext() ? left.next() : null;
                }
                if (old != null && old.getLong(id) == rowId && equalValues(old, row, readType)) {
                    same.add(rowId);
                }
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to compare Data Evolution snapshot rows", e);
        }
        return same;
    }

    static boolean equalValues(InternalRow a, InternalRow b, RowType type) {
        for (int i = 0; i < type.getFieldCount() - 1; i++) {
            Object left = InternalRowUtils.get(a, i, type.getTypeAt(i));
            Object right = InternalRowUtils.get(b, i, type.getTypeAt(i));
            if (!InternalRowUtils.equals(
                    left, right, type.getTypeAt(i), RowDiffSplit::equalBlobs)) {
                return false;
            }
        }
        return true;
    }

    private static boolean equalBlobs(Blob left, Blob right) {
        if (left.equals(right)) {
            return true;
        }
        if (left instanceof BlobRef && right instanceof BlobRef) {
            long a = left.toDescriptor().length();
            long b = right.toDescriptor().length();
            if (a >= 0 && b >= 0 && a != b) {
                return false;
            }
        }
        try (InputStream a = left.newInputStream();
                InputStream b = right.newInputStream()) {
            byte[] x = new byte[8192];
            byte[] y = new byte[x.length];
            while (true) {
                int size = ByteStreams.read(a, x, 0, x.length);
                if (size != ByteStreams.read(b, y, 0, y.length) || !Arrays.equals(x, y)) {
                    return false;
                }
                if (size < x.length) {
                    return true;
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    void serializeDiff(DataOutputView out) throws IOException {
        super.serialize(out);
        out.writeLong(schemaId);
        out.writeInt(projection.length);
        for (int field : projection) {
            out.writeInt(field);
        }
        out.writeInt(before.size());
        for (Split split : before) {
            ((IndexedSplit) split).serialize(out);
        }
    }

    static RowDiffSplit deserializeDiff(DataInputView in) throws IOException {
        IndexedSplit end = IndexedSplit.deserialize(in);
        long schemaId = in.readLong();
        int[] fields = new int[in.readInt()];
        for (int i = 0; i < fields.length; i++) {
            fields[i] = in.readInt();
        }
        int size = in.readInt();
        List<Split> before = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            before.add(IndexedSplit.deserialize(in));
        }
        return new RowDiffSplit(end, before, schemaId, fields);
    }
}
