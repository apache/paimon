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

package org.apache.paimon.globalindex.sorted;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.globalindex.CompositeKeySerializer;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexKeyExtractor;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.bitmap.MultiValueGlobalIndexer;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarBinaryType;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.SortUtil;

import java.io.Closeable;
import java.io.IOException;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.calcRowRange;
import static org.assertj.core.api.Assertions.assertThat;

/** Utilities for building sorted indexes in tests without exposing a test-only production API. */
public final class SortedGlobalIndexTestUtils {

    private SortedGlobalIndexTestUtils() {}

    public static void buildArrayIndex(
            FileStoreTable table, GenericArray[] tags, String children, long firstRow)
            throws Exception {
        DataField tagsField = table.rowType().getField("tags");
        Options options = table.coreOptions().toConfiguration();
        options.setString("fields.tags.index-options", "{\"fields\":\"" + children + "\"}");
        MultiValueGlobalIndexer indexer = new MultiValueGlobalIndexer(tagsField, options);
        List<Map.Entry<Object, Long>> keys = new ArrayList<>();
        for (int i = 0; i < tags.length; i++) {
            final long rowId = i;
            indexer.keyExtractor()
                    .extract(tags[i], key -> keys.add(new AbstractMap.SimpleEntry<>(key, rowId)));
        }
        keys.sort((a, b) -> SortUtil.compareBinary((byte[]) a.getKey(), (byte[]) b.getKey()));
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table, "multivalue", Collections.singletonList(tagsField), options);
        for (Map.Entry<Object, Long> key : keys) {
            writer.write(key.getKey(), key.getValue());
        }
        List<IndexFileMeta> indexFiles =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        new Range(firstRow, firstRow + tags.length - 1),
                        tagsField.id(),
                        "multivalue",
                        writer.finish(tags.length));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(
                    Collections.singletonList(
                            new CommitMessageImpl(
                                    BinaryRow.EMPTY_ROW,
                                    0,
                                    null,
                                    DataIncrement.indexIncrement(indexFiles),
                                    CompactIncrement.emptyIncrement())));
        }
    }

    /** Delete physical index files without changing manifests, and restore them on close. */
    public static Closeable deleteIndexFiles(FileStoreTable table, int fieldCount)
            throws IOException {
        Map<Path, byte[]> files = new LinkedHashMap<>();
        for (IndexManifestEntry entry : table.store().newIndexFileHandler().scanEntries()) {
            IndexFileMeta file = entry.indexFile();
            if (file.globalIndexMeta().getIndexedFieldIds().size() == fieldCount) {
                Path path = table.store().pathFactory().globalIndexFileFactory().toPath(file);
                files.put(path, IOUtils.readFully(table.fileIO().newInputStream(path), true));
                assertThat(table.fileIO().delete(path, false)).isTrue();
            }
        }
        assertThat(files).isNotEmpty();
        return () -> {
            for (Map.Entry<Path, byte[]> file : files.entrySet()) {
                try (PositionOutputStream out =
                        table.fileIO().newOutputStream(file.getKey(), false)) {
                    out.write(file.getValue());
                }
            }
        };
    }

    public static List<CommitMessage> buildIndex(
            FileStoreTable table,
            String indexType,
            String indexFieldName,
            DataSplit dataSplit,
            long scanSnapshotId)
            throws Exception {
        return buildIndex(
                table,
                indexType,
                Collections.singletonList(indexFieldName),
                dataSplit,
                scanSnapshotId);
    }

    public static List<CommitMessage> buildIndex(
            FileStoreTable table,
            String indexType,
            List<String> indexFieldNames,
            DataSplit dataSplit,
            long scanSnapshotId)
            throws Exception {
        SortedGlobalIndexWriter writer =
                new SortedGlobalIndexWriter(table, indexType).withIndexFields(indexFieldNames);
        List<String> readFields = new ArrayList<>(indexFieldNames);
        readFields.add(SpecialFields.ROW_ID.name());
        RowType readRowType = SpecialFields.rowTypeWithRowId(table.rowType()).project(readFields);
        InternalRow.FieldGetter[] getters = new InternalRow.FieldGetter[indexFieldNames.size()];
        for (int i = 0; i < getters.length; i++) {
            getters[i] = InternalRow.createFieldGetter(readRowType.getTypeAt(i), i);
        }
        GlobalIndexKeyExtractor keyExtractor = writer.keyExtractor();
        List<Pair<Object, Long>> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                        table.newReadBuilder()
                                .withReadType(readRowType)
                                .newRead()
                                .createReader(Collections.singletonList(dataSplit));
                CloseableIterator<InternalRow> iterator = reader.toCloseableIterator()) {
            while (iterator.hasNext()) {
                InternalRow row = iterator.next();
                Object value;
                if (getters.length == 1) {
                    value = getters[0].getFieldOrNull(row);
                } else {
                    GenericRow tuple = new GenericRow(getters.length);
                    for (int i = 0; i < getters.length; i++) {
                        tuple.setField(i, getters[i].getFieldOrNull(row));
                    }
                    value = tuple;
                }
                long rowId = row.getLong(getters.length);
                keyExtractor.extract(
                        value,
                        key ->
                                rows.add(
                                        Pair.of(
                                                InternalRowUtils.copy(key, keyExtractor.keyType()),
                                                rowId)));
            }
        }

        Comparator<Object> comparator;
        if (keyExtractor.keyType() instanceof VarBinaryType) {
            comparator = (a, b) -> SortUtil.compareBinary((byte[]) a, (byte[]) b);
        } else if (keyExtractor.keyType() instanceof RowType) {
            comparator =
                    new CompositeKeySerializer((RowType) keyExtractor.keyType()).createComparator();
        } else {
            comparator = KeySerializer.create(keyExtractor.keyType()).createComparator();
        }
        rows.sort(
                (left, right) -> {
                    if (left.getKey() == null) {
                        return right.getKey() == null
                                ? Long.compare(left.getValue(), right.getValue())
                                : -1;
                    }
                    int comparison =
                            right.getKey() == null
                                    ? 1
                                    : comparator.compare(left.getKey(), right.getKey());
                    return comparison == 0
                            ? Long.compare(left.getValue(), right.getValue())
                            : comparison;
                });

        List<InternalRow> sortedRows = new ArrayList<>(rows.size());
        for (Pair<Object, Long> row : rows) {
            sortedRows.add(GenericRow.of(row.getKey(), row.getValue()));
        }
        Range rowRange = calcRowRange(dataSplit);
        return writer.buildForSinglePartition(
                rowRange, dataSplit.partition(), sortedRows.iterator(), scanSnapshotId);
    }
}
