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

package org.apache.paimon.globalindex.rtree;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.globalindex.rtree.RTreeIndexFile.Entry;
import org.apache.paimon.globalindex.rtree.RTreeSpillBuffer.Codec;
import org.apache.paimon.globalindex.rtree.RTreeSpillBuffer.Cursor;
import org.apache.paimon.globalindex.rtree.RTreeSpillBuffer.SpillBudget;

import org.davidmoten.hilbert.HilbertCurve;
import org.davidmoten.hilbert.SmallHilbertCurve;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.zip.CRC32;

import static org.apache.paimon.globalindex.rtree.RTreeIndexFile.ROW_BLOCK_BUFFER_BYTES;
import static org.apache.paimon.globalindex.rtree.RTreeSpillSorter.closeAll;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Writes the packed pages and row IDs of one R-tree index file. */
public class RTreeIndexWriter implements GlobalIndexSingleColumnWriter, Closeable {

    private static final int BUILD_BUFFER_ROWS = 65536;
    private static final SmallHilbertCurve HILBERT_CURVE =
            HilbertCurve.small().bits(16).dimensions(2);
    private static final Codec<Long> ROW_CODEC =
            new Codec<Long>() {
                @Override
                public void write(DataOutputStream output, Long value) throws IOException {
                    output.writeLong(value);
                }

                @Override
                public Long read(DataInputStream input) throws IOException {
                    return input.readLong();
                }
            };
    private static final Codec<Entry> ENTRY_CODEC =
            new Codec<Entry>() {
                @Override
                public void write(DataOutputStream output, Entry entry) throws IOException {
                    output.writeDouble(entry.box.minX());
                    output.writeDouble(entry.box.minY());
                    output.writeDouble(entry.box.maxX());
                    output.writeDouble(entry.box.maxY());
                    output.writeLong(entry.id);
                }

                @Override
                public Entry read(DataInputStream input) throws IOException {
                    BoundingBox box =
                            BoundingBox.of(
                                    input.readDouble(),
                                    input.readDouble(),
                                    input.readDouble(),
                                    input.readDouble());
                    return new Entry(box, input.readLong());
                }
            };
    private static final Codec<SortedEntry> SORTED_CODEC =
            new Codec<SortedEntry>() {
                @Override
                public void write(DataOutputStream output, SortedEntry entry) throws IOException {
                    ENTRY_CODEC.write(output, entry.entry);
                    output.writeLong(entry.hilbert);
                }

                @Override
                public SortedEntry read(DataInputStream input) throws IOException {
                    return new SortedEntry(ENTRY_CODEC.read(input), input.readLong());
                }
            };
    private static final Comparator<SortedEntry> HILBERT_ORDER =
            Comparator.comparingLong((SortedEntry entry) -> entry.hilbert)
                    .thenComparingLong(entry -> entry.entry.id);

    private final GlobalIndexFileWriter files;
    private final int pageSize;
    private final int bufferRows;
    private final boolean presorted;
    private final @Nullable SpillBudget spillBudget;
    private final BufferedRows rows;
    private final PageWriter pages;
    private boolean finished;

    RTreeIndexWriter(GlobalIndexFileWriter files, int pageSize) {
        this(files, pageSize, BUILD_BUFFER_ROWS);
    }

    RTreeIndexWriter(GlobalIndexFileWriter files, int pageSize, int bufferRows) {
        this(files, pageSize, bufferRows, false, null);
    }

    static RTreeIndexWriter presorted(
            GlobalIndexFileWriter files,
            int pageSize,
            @Nullable Path spillDirectory,
            long spillLimit) {
        return new RTreeIndexWriter(
                files,
                pageSize,
                BUILD_BUFFER_ROWS,
                true,
                new SpillBudget(spillDirectory, spillLimit));
    }

    private RTreeIndexWriter(
            GlobalIndexFileWriter files,
            int pageSize,
            int bufferRows,
            boolean presorted,
            @Nullable SpillBudget spillBudget) {
        checkArgument(bufferRows > 0, "R-tree build buffer must hold at least one row.");
        this.files = files;
        this.pageSize = pageSize;
        this.bufferRows = bufferRows;
        this.presorted = presorted;
        this.spillBudget = spillBudget;
        this.rows = new BufferedRows();
        this.pages = new PageWriter();
    }

    @Override
    public void write(@Nullable Object key, long relativeRowId) {
        checkState(!finished, "R-tree writer is already finished or closed.");
        BoundingBox bounds =
                key == null
                        ? null
                        : presorted
                                ? RTreeIndexKeyExtractor.bounds((InternalRow) key)
                                : BoundingBox.fromWkb((byte[]) key);
        append(bounds, relativeRowId);
    }

    private void append(@Nullable BoundingBox box, long relativeRowId) {
        checkArgument(
                relativeRowId >= 0 && relativeRowId < Long.MAX_VALUE,
                "R-tree relative row ID must be non-negative and less than Long.MAX_VALUE.");
        checkState(
                rows.rowCount() < RTreeIndexFile.MAX_ROWS_PER_FILE,
                "R-tree file exceeds the maximum source row count.");
        try {
            Entry entry = rows.add(box, relativeRowId);
            if (entry != null) {
                if (presorted) {
                    pages.addLeaf(entry);
                } else {
                    rows.entries.add(entry);
                }
            }
        } catch (IOException e) {
            try {
                close();
            } catch (UncheckedIOException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw new UncheckedIOException("Failed to write R-tree build records.", e);
        }
    }

    @Override
    public List<ResultEntry> finish() {
        checkState(!finished, "R-tree writer is already finished or closed.");
        finished = true;
        if (rows.rowCount() == 0) {
            return Collections.emptyList();
        }
        try (BufferedRows current = rows;
                PageWriter writer = pages) {
            if (!presorted) {
                writeSortedLeaves(current, writer);
            }
            writer.finishTree();
            RTreeIndexFile.Metadata meta = current.metadata();
            PositionOutputStream output = writer.output();
            writeRowBlock(output, current.nulls);
            writeRowBlock(output, current.nonNulls);
            output.write(meta.bytes);
            return Collections.singletonList(
                    new ResultEntry(writer.filePath, meta.rowCount(), meta.bytes));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write R-tree index.", e);
        }
    }

    private void writeSortedLeaves(BufferedRows current, PageWriter writer) throws IOException {
        current.verifyUniqueIds();
        try (RTreeSpillSorter<SortedEntry> sorter =
                new RTreeSpillSorter<>(bufferRows, SORTED_CODEC, HILBERT_ORDER)) {
            prepareSort(current, sorter);
            try (Cursor<SortedEntry> sorted = sorter.open()) {
                for (SortedEntry entry = sorted.next(); entry != null; entry = sorted.next()) {
                    writer.addLeaf(entry.entry);
                }
            }
        }
    }

    private void prepareSort(BufferedRows data, RTreeSpillSorter<SortedEntry> sorter)
            throws IOException {
        if (data.entries.size() == 0) {
            return;
        }
        try (Cursor<Entry> input = data.entries.open()) {
            for (Entry entry = input.next(); entry != null; entry = input.next()) {
                BoundingBox box = entry.box;
                sorter.add(
                        new SortedEntry(
                                entry,
                                hilbertKey(
                                        box.minX() / 2 + box.maxX() / 2,
                                        box.minY() / 2 + box.maxY() / 2,
                                        data.bounds)));
            }
        }
        data.entries.close();
    }

    private static long hilbertKey(double x, double y, BoundingBox bounds) {
        return HILBERT_CURVE.index(
                normalize(x, bounds.minX(), bounds.maxX()),
                normalize(y, bounds.minY(), bounds.maxY()));
    }

    private RTreeSpillBuffer<Entry> newEntryBuffer() {
        return new RTreeSpillBuffer<>(bufferRows, ENTRY_CODEC, spillBudget, 5 * Long.BYTES);
    }

    private long writeLevel(
            PositionOutputStream output,
            Cursor<Entry> entries,
            int items,
            int depth,
            long pageId,
            RTreeSpillBuffer<Entry> parents)
            throws IOException {
        for (int remaining = items; remaining > 0; ) {
            int count = Math.min(pageSize, remaining);
            byte[] bytes = new byte[RTreeIndexFile.pageBytes(pageSize)];
            ByteBuffer page = ByteBuffer.wrap(bytes);
            page.putInt(count).putInt(depth);
            BoundingBox bounds = BoundingBox.empty();
            for (int i = 0; i < count; i++) {
                Entry entry = Objects.requireNonNull(entries.next());
                RTreeIndexFile.putBox(page, entry.box);
                page.putLong(entry.id);
                bounds = bounds.union(entry.box);
            }
            RTreeIndexFile.checksum(bytes);
            output.write(bytes);
            parents.add(new Entry(bounds, pageId++));
            remaining -= count;
        }
        return pageId;
    }

    private static void writeRowBlock(PositionOutputStream output, RTreeSpillBuffer<Long> ids)
            throws IOException {
        CRC32 crc = new CRC32();
        ByteBuffer buffer =
                ByteBuffer.allocate(
                        Math.min(ROW_BLOCK_BUFFER_BYTES, Math.max(1, ids.size()) * Long.BYTES));
        try (Cursor<Long> input = ids.open()) {
            for (Long id = input.next(); id != null; id = input.next()) {
                buffer.putLong(id);
                if (!buffer.hasRemaining()) {
                    crc.update(buffer.array());
                    output.write(buffer.array());
                    buffer.clear();
                }
            }
        }
        crc.update(buffer.array(), 0, buffer.position());
        output.write(buffer.array(), 0, buffer.position());
        output.write(ByteBuffer.allocate(Integer.BYTES).putInt((int) crc.getValue()).array());
    }

    private static long normalize(double center, double min, double max) {
        // Halving first avoids overflow when the extent spans most of the double domain.
        double extent = max / 2 - min / 2;
        if (extent == 0) {
            return 0;
        }
        return Math.max(0L, Math.min(65535L, (long) (65535 * ((center / 2 - min / 2) / extent))));
    }

    @Override
    public void close() {
        finished = true;
        try {
            closeAll(Arrays.asList(pages, rows));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to clean up R-tree build records.", e);
        }
    }

    private final class PageWriter implements Closeable {
        private final List<Entry> leafPage = new ArrayList<>(pageSize);
        private final RTreeSpillBuffer<Entry> leafSummaries = newEntryBuffer();
        private @Nullable PositionOutputStream output;
        private String filePath;

        private PositionOutputStream output() throws IOException {
            if (output == null) {
                filePath = files.newFilePath("rtree");
                output = files.newOutputStream(filePath);
            }
            return output;
        }

        private void addLeaf(Entry entry) throws IOException {
            leafPage.add(entry);
            if (leafPage.size() == pageSize) {
                flushLeafPage();
            }
        }

        private void flushLeafPage() throws IOException {
            if (!leafPage.isEmpty()) {
                writeLevel(
                        output(),
                        RTreeSpillBuffer.inMemory(leafPage),
                        leafPage.size(),
                        0,
                        leafSummaries.size(),
                        leafSummaries);
                leafPage.clear();
            }
        }

        private void finishTree() throws IOException {
            flushLeafPage();
            long nextPage = leafSummaries.size();
            RTreeSpillBuffer<Entry> parents = leafSummaries;
            try {
                int depth = 1;
                while (parents.size() > 1) {
                    RTreeSpillBuffer<Entry> level = parents;
                    parents = newEntryBuffer();
                    try (RTreeSpillBuffer<Entry> previous = level;
                            Cursor<Entry> input = previous.open()) {
                        nextPage =
                                writeLevel(
                                        output(),
                                        input,
                                        previous.size(),
                                        depth++,
                                        nextPage,
                                        parents);
                    }
                }
            } finally {
                parents.close();
            }
        }

        @Override
        public void close() throws IOException {
            leafPage.clear();
            try (PositionOutputStream stream = output) {
                output = null;
                leafSummaries.close();
            }
        }
    }

    private final class BufferedRows implements Closeable {
        private final RTreeSpillBuffer<Entry> entries = newEntryBuffer();
        private final RTreeSpillBuffer<Long> nulls =
                new RTreeSpillBuffer<>(bufferRows, ROW_CODEC, spillBudget, Long.BYTES);
        private final RTreeSpillBuffer<Long> nonNulls =
                new RTreeSpillBuffer<>(bufferRows, ROW_CODEC, spillBudget, Long.BYTES);
        private BoundingBox bounds = BoundingBox.empty();
        private int items;
        private long firstRow = Long.MAX_VALUE;
        private long lastRow = -1;
        private boolean unorderedIds;

        private int rowCount() {
            return nulls.size() + nonNulls.size();
        }

        @Nullable
        private Entry add(@Nullable BoundingBox box, long rowId) throws IOException {
            unorderedIds |= rowId <= lastRow;
            firstRow = Math.min(firstRow, rowId);
            lastRow = Math.max(lastRow, rowId);
            if (box == null) {
                nulls.add(rowId);
            } else {
                nonNulls.add(rowId);
                if (!box.isEmpty()) {
                    bounds = bounds.union(box);
                    items++;
                    return new Entry(box, rowId);
                }
            }
            return null;
        }

        private RTreeIndexFile.Metadata metadata() {
            return new RTreeIndexFile.Metadata(
                    pageSize, items, nulls.size(), nonNulls.size(), firstRow, lastRow, bounds);
        }

        private void verifyUniqueIds() throws IOException {
            if (!unorderedIds) {
                return;
            }
            try (RTreeSpillSorter<Long> sorter =
                    new RTreeSpillSorter<>(bufferRows, ROW_CODEC, Long::compare)) {
                for (RTreeSpillBuffer<Long> ids : Arrays.asList(nulls, nonNulls)) {
                    try (Cursor<Long> input = ids.open()) {
                        for (Long id = input.next(); id != null; id = input.next()) {
                            sorter.add(id);
                        }
                    }
                }
                try (Cursor<Long> sorted = sorter.open()) {
                    long previous = -1;
                    for (Long id = sorted.next(); id != null; id = sorted.next()) {
                        checkArgument(id != previous, "Duplicate R-tree source row ID.");
                        previous = id;
                    }
                }
            }
        }

        @Override
        public void close() throws IOException {
            closeAll(Arrays.asList(entries, nulls, nonNulls));
        }
    }

    private static final class SortedEntry {
        final RTreeIndexFile.Entry entry;
        final long hilbert;

        private SortedEntry(RTreeIndexFile.Entry entry, long hilbert) {
            this.entry = entry;
            this.hilbert = hilbert;
        }
    }
}
