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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.TableQueryAuthResult;
import org.apache.paimon.data.AudioFrameDescriptor;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.data.BlobRef;
import org.apache.paimon.data.BlobView;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.VideoFrameDescriptor;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataInputView;
import org.apache.paimon.io.DataOutputView;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BlobDescriptorReadUtils;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.BlobDescriptorResolvingRow;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.paimon.utils.RowRangeIndex;
import org.apache.paimon.utils.UriReaderFactory;

import org.apache.paimon.shade.guava30.com.google.common.io.ByteStreams;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiPredicate;
import java.util.stream.Collectors;

/** End-snapshot candidates with the matching start-snapshot files for worker-side comparison. */
public final class RowDiffSplit extends IndexedSplit {
    private static final long serialVersionUID = 1L;
    private final List<Split> before;
    private final long schemaId;
    private final int[] projection;
    private final Set<String> comparisonOnly;

    RowDiffSplit(
            IndexedSplit end,
            List<Split> before,
            long schemaId,
            int[] projection,
            Set<String> comparisonOnly) {
        super(end.dataSplit(), end.rowRanges(), null);
        this.before = before;
        this.schemaId = schemaId;
        this.projection = projection;
        this.comparisonOnly = comparisonOnly;
    }

    @Override
    public boolean equals(Object other) {
        if (!super.equals(other)) {
            return false;
        }
        RowDiffSplit that = (RowDiffSplit) other;
        return schemaId == that.schemaId
                && Arrays.equals(projection, that.projection)
                && before.equals(that.before)
                && comparisonOnly.equals(that.comparisonOnly);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                super.hashCode(), before, schemaId, Arrays.hashCode(projection), comparisonOnly);
    }

    @Override
    public OptionalLong mergedRowCount() {
        // Candidate counts are not exact until the two versions have been compared.
        return OptionalLong.empty();
    }

    /** Pair the two endpoint inventories by row ID even if compaction changed file boundaries. */
    public static List<Split> attach(
            List<DataSplit> start,
            List<Split> end,
            long schemaId,
            int[] projection,
            Set<DataFileMeta> comparisonOnly) {
        NavigableMap<Range, DataSplit> starts =
                new TreeMap<>(Comparator.comparingLong(range -> range.from));
        for (DataSplit split : start) {
            for (Range range :
                    GlobalIndexBuilderUtils.calcRowRanges(Collections.singletonList(split))) {
                starts.put(range, split);
            }
        }
        List<Split> result = new ArrayList<>();
        for (Split split : end) {
            IndexedSplit indexed = (IndexedSplit) split;
            List<Split> before = matchingSplits(starts, indexed.rowRanges());
            DataSplit data = indexed.dataSplit();
            Set<String> extra =
                    data.dataFiles().stream()
                            .filter(comparisonOnly::contains)
                            .map(DataFileMeta::fileName)
                            .collect(Collectors.toSet());
            result.add(
                    before.isEmpty()
                            ? new IndexedSplit(outputSplit(data, extra), indexed.rowRanges(), null)
                            : new RowDiffSplit(indexed, before, schemaId, projection, extra));
        }
        return result;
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

    // Avoid a multi-file merge that loses physical file paths and row positions.
    private static DataSplit outputSplit(DataSplit data, Set<String> comparisonOnly) {
        return comparisonOnly.isEmpty()
                ? data
                : data.filterDataFile(file -> !comparisonOnly.contains(file.fileName())).get();
    }

    List<String> comparisonFields(TableSchema schema, SchemaManager manager) {
        RowType current = schema.logicalRowType();
        RowType historical =
                schema.id() == schemaId ? current : manager.schema(schemaId).logicalRowType();
        RowType compared = historical.project(projection);
        for (String name : compared.getFieldNames()) {
            if (!current.containsField(name)
                    || historical.getField(name).id() != current.getField(name).id()) {
                throw new IllegalArgumentException(
                        "Cannot authorize historical DIFF column " + name);
            }
        }
        return compared.getFieldNames();
    }

    IndexedSplit refine(
            FileStoreTable table,
            @Nullable TableQueryAuthResult auth,
            @Nullable ReadBatchSizer sizer) {
        RoaringNavigableMap64 keep = new RoaringNavigableMap64();
        rowRanges().forEach(keep::addRange);
        // Both column positions and descriptor declarations belong to the end snapshot.
        TableSchema historical =
                table.schema().id() == schemaId ? null : table.schemaManager().schema(schemaId);
        RowType endpoint = historical == null ? table.rowType() : historical.logicalRowType();
        Set<String> descriptorFields =
                (historical == null
                                ? table.coreOptions()
                                : CoreOptions.fromMap(historical.options()))
                        .blobDescriptorField();
        RowType columns = endpoint.project(projection);
        RowType readType = SpecialFields.rowTypeWithRowId(columns);
        List<DataField> recheck = new ArrayList<>();
        if (auth != null && historical != null) {
            RowType current = table.rowType();
            auth.validateReadableWithoutRename(current, endpoint);
            Set<String> fields = ReadTransform.requiredFields(readType, null, auth);
            Set<String> masked = auth.extractColumnMasking().keySet();
            fields.addAll(masked);
            // Only rule inputs and mask targets require current types.
            List<DataField> projected = new ArrayList<>();
            for (DataField field : columns.getFields()) {
                DataField input =
                        fields.contains(field.name()) ? current.getField(field.name()) : field;
                projected.add(input);
                if (!masked.contains(field.name()) && !input.type().equals(field.type())) {
                    recheck.add(field);
                }
            }
            readType = SpecialFields.rowTypeWithRowId(new RowType(projected));
        }
        RoaringNavigableMap64 same =
                unchanged(table, readType, descriptorFields, auth, sizer, before, rowRanges());
        if (!recheck.isEmpty() && !same.isEmpty()) {
            // A rule input cast (e.g. INT to FLOAT) may hide a difference. Recheck only
            // unmasked columns and IDs authorized on both sides, in their original types.
            RowRangeIndex allowed = RowRangeIndex.fromBitmap(same);
            List<Split> start = new ArrayList<>();
            for (Split split : before) {
                IndexedSplit indexed = (IndexedSplit) split;
                List<Range> ranges = new ArrayList<>();
                for (Range range : indexed.rowRanges()) {
                    ranges.addAll(allowed.intersectedRanges(range.from, range.to));
                }
                if (!ranges.isEmpty()) {
                    start.add(new IndexedSplit(indexed.dataSplit(), ranges, null));
                }
            }
            RowType original = SpecialFields.rowTypeWithRowId(new RowType(recheck));
            same.and(
                    unchanged(
                            table,
                            original,
                            descriptorFields,
                            null,
                            sizer,
                            start,
                            allowed.ranges()));
        }
        keep.andNot(same);
        return new IndexedSplit(outputSplit(dataSplit(), comparisonOnly), keep.toRangeList(), null);
    }

    private RoaringNavigableMap64 unchanged(
            FileStoreTable table,
            RowType readType,
            Set<String> descriptorFields,
            @Nullable TableQueryAuthResult auth,
            @Nullable ReadBatchSizer sizer,
            List<Split> start,
            List<Range> ranges) {
        int id = readType.getFieldCount() - 1;
        RoaringNavigableMap64 same = new RoaringNavigableMap64();
        List<Split> leftSplits = start;
        Split rightSplit = new IndexedSplit(dataSplit(), ranges, null);
        if (auth != null) {
            if (auth.extractColumnMasking().containsKey(SpecialFields.ROW_ID.name())) {
                throw new IllegalArgumentException("DIFF requires an unmasked _ROW_ID.");
            }
            leftSplits = auth.convertPlan(() -> start).splits();
            rightSplit = new QueryAuthSplit(rightSplit, auth);
        }
        int[] descriptors =
                descriptorFields.stream()
                        .mapToInt(readType::getFieldIndex)
                        .filter(i -> i >= 0)
                        .toArray();
        UriReaderFactory factory =
                BlobDescriptorReadUtils.createUriReaderFactory(table, descriptors);
        // The streams can differ due to inserts and deletion vectors. Compare only matching IDs.
        try (CloseableIterator<InternalRow> left =
                        comparisonRows(table, readType, sizer, leftSplits, descriptors, factory);
                CloseableIterator<InternalRow> right =
                        comparisonRows(
                                table,
                                readType,
                                sizer,
                                Collections.singletonList(rightSplit),
                                descriptors,
                                factory)) {
            RowComparison comparison = new RowComparison();
            InternalRow old = left.hasNext() ? left.next() : null;
            while (old != null && right.hasNext()) {
                InternalRow row = right.next();
                long rowId = row.getLong(id);
                while (old != null && old.getLong(id) < rowId) {
                    old = left.hasNext() ? left.next() : null;
                }
                if (old != null
                        && old.getLong(id) == rowId
                        && comparison.equalValues(old, row, readType)) {
                    same.add(rowId);
                }
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to compare Data Evolution snapshot rows", e);
        }
        return same;
    }

    private static CloseableIterator<InternalRow> comparisonRows(
            FileStoreTable table,
            RowType readType,
            @Nullable ReadBatchSizer sizer,
            List<Split> splits,
            int[] descriptors,
            @Nullable UriReaderFactory factory)
            throws IOException {
        InnerTableRead read = table.newRead().withReadType(readType);
        if (sizer != null) {
            read.withReadBatchSizer(sizer);
        }
        RecordReader<InternalRow> reader = read.createReader(splits);
        if (factory != null) {
            BlobDescriptorResolvingRow resolved =
                    new BlobDescriptorResolvingRow(factory, descriptors);
            reader = reader.transform(resolved::replace);
        }
        return reader.toCloseableIterator();
    }

    static final class RowComparison {
        private BlobComparison[] columns;

        boolean equalValues(InternalRow a, InternalRow b, RowType type) {
            if (columns == null) {
                columns = new BlobComparison[type.getFieldCount() - 1];
                Arrays.setAll(columns, i -> new BlobComparison());
            }
            for (int i = 0; i < type.getFieldCount() - 1; i++) {
                Object left = InternalRowUtils.get(a, i, type.getTypeAt(i));
                Object right = InternalRowUtils.get(b, i, type.getTypeAt(i));
                if (!InternalRowUtils.equals(left, right, type.getTypeAt(i), columns[i])) {
                    return false;
                }
            }
            return true;
        }
    }

    private static final class BlobComparison implements BiPredicate<Blob, Blob> {
        // Adjacent frames often share a payload. Keep only the last pair per column.
        private BlobDescriptor lastLeft;
        private BlobDescriptor lastRight;
        private boolean lastEqual;

        @Override
        public boolean test(Blob left, Blob right) {
            if ((left instanceof BlobView && !((BlobView) left).isResolved())
                    || (right instanceof BlobView && !((BlobView) right).isResolved())) {
                return left instanceof BlobView
                        && right instanceof BlobView
                        && ((BlobView) left).viewStruct().equals(((BlobView) right).viewStruct());
            }
            BlobDescriptor aDesc = descriptor(left);
            BlobDescriptor bDesc = descriptor(right);
            if (aDesc instanceof VideoFrameDescriptor || bDesc instanceof VideoFrameDescriptor) {
                if (!(aDesc instanceof VideoFrameDescriptor)
                        || !(bDesc instanceof VideoFrameDescriptor)
                        || ((VideoFrameDescriptor) aDesc).frameIndex()
                                != ((VideoFrameDescriptor) bDesc).frameIndex()) {
                    return false;
                }
                BlobDescriptor a = ((VideoFrameDescriptor) aDesc).payloadDescriptor();
                BlobDescriptor b = ((VideoFrameDescriptor) bDesc).payloadDescriptor();
                return equalMediaPayloads(left, right, a, b);
            }
            if (aDesc instanceof AudioFrameDescriptor || bDesc instanceof AudioFrameDescriptor) {
                if (!(aDesc instanceof AudioFrameDescriptor)
                        || !(bDesc instanceof AudioFrameDescriptor)) {
                    return false;
                }
                AudioFrameDescriptor a = (AudioFrameDescriptor) aDesc;
                AudioFrameDescriptor b = (AudioFrameDescriptor) bDesc;
                return a.startSample() == b.startSample()
                        && a.sampleCount() == b.sampleCount()
                        && a.streamIndex() == b.streamIndex()
                        && equalMediaPayloads(
                                left, right, a.payloadDescriptor(), b.payloadDescriptor());
            }
            return equalPayloads(left, right, aDesc, bDesc);
        }

        private boolean equalMediaPayloads(
                Blob left, Blob right, BlobDescriptor a, BlobDescriptor b) {
            if (!a.equals(lastLeft) || !b.equals(lastRight)) {
                lastEqual = equalPayloads(left, right, a, b);
                lastLeft = a;
                lastRight = b;
            }
            return lastEqual;
        }
    }

    private static boolean equalPayloads(
            Blob left, Blob right, @Nullable BlobDescriptor aDesc, @Nullable BlobDescriptor bDesc) {
        if (aDesc != null && bDesc != null) {
            if (aDesc.equals(bDesc)) {
                return true;
            }
            if (aDesc.length() >= 0 && bDesc.length() >= 0 && aDesc.length() != bDesc.length()) {
                return false;
            }
        } else if (left.equals(right)) {
            return true;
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

    @Nullable
    private static BlobDescriptor descriptor(Blob blob) {
        return blob instanceof BlobRef || blob instanceof BlobView ? blob.toDescriptor() : null;
    }

    void serializeDiff(DataOutputView out) throws IOException {
        super.serialize(out);
        for (DataFileMeta file : dataSplit().dataFiles()) {
            out.writeBoolean(comparisonOnly.contains(file.fileName()));
        }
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
        Set<String> comparisonOnly = new HashSet<>();
        for (DataFileMeta file : end.dataSplit().dataFiles()) {
            if (in.readBoolean()) {
                comparisonOnly.add(file.fileName());
            }
        }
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
        return new RowDiffSplit(end, before, schemaId, fields, comparisonOnly);
    }
}
