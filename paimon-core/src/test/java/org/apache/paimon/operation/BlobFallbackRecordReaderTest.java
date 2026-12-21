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

package org.apache.paimon.operation;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BlobArrayPlaceholder;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.BlobMapPlaceholder;
import org.apache.paimon.data.BlobPlaceholder;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.deletionvectors.ApplyDeletionVectorReader;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.operation.BlobFallbackRecordReader.BlobSequenceGroupRecordReader;
import org.apache.paimon.reader.EmptyFileRecordReader;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReader.RecordIterator;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link BlobFallbackRecordReader}. */
public class BlobFallbackRecordReaderTest {

    private static final int BLOB_INDEX = 0;
    private static final String BLOB_FIELD = "blob_col";
    private static final RowType READ_ROW_TYPE =
            new RowType(
                    Arrays.asList(
                            new DataField(BLOB_INDEX, BLOB_FIELD, DataTypes.BLOB()),
                            new DataField(1, SpecialFields.ROW_ID.name(), DataTypes.BIGINT()),
                            new DataField(
                                    2, SpecialFields.SEQUENCE_NUMBER.name(), DataTypes.BIGINT())));
    private static final RowType READ_ROW_TYPE_WITH_ROW_ID_ONLY =
            new RowType(
                    Arrays.asList(
                            new DataField(BLOB_INDEX, BLOB_FIELD, DataTypes.BLOB()),
                            new DataField(1, SpecialFields.ROW_ID.name(), DataTypes.BIGINT())));
    private static final RowType READ_ROW_TYPE_WITH_SEQUENCE_ONLY =
            new RowType(
                    Arrays.asList(
                            new DataField(BLOB_INDEX, BLOB_FIELD, DataTypes.BLOB()),
                            new DataField(
                                    1, SpecialFields.SEQUENCE_NUMBER.name(), DataTypes.BIGINT())));
    private static final RowType READ_ARRAY_ROW_TYPE =
            new RowType(
                    Arrays.asList(
                            new DataField(
                                    BLOB_INDEX, BLOB_FIELD, DataTypes.ARRAY(DataTypes.BLOB())),
                            new DataField(1, SpecialFields.ROW_ID.name(), DataTypes.BIGINT()),
                            new DataField(
                                    2, SpecialFields.SEQUENCE_NUMBER.name(), DataTypes.BIGINT())));
    private static final RowType READ_MAP_ROW_TYPE =
            new RowType(
                    Arrays.asList(
                            new DataField(
                                    BLOB_INDEX,
                                    BLOB_FIELD,
                                    DataTypes.MAP(DataTypes.STRING(), DataTypes.BLOB())),
                            new DataField(1, SpecialFields.ROW_ID.name(), DataTypes.BIGINT()),
                            new DataField(
                                    2, SpecialFields.SEQUENCE_NUMBER.name(), DataTypes.BIGINT())));

    @Test
    public void testBlobSequenceGroupReaderWithRowRanges() throws Exception {
        List<DataFileMeta> files =
                Arrays.asList(blobFile("blob1", 0, 3, 10), blobFile("blob2", 5, 2, 10));
        List<Range> rowRanges = ranges(1, 1, 3, 5);

        ReadResult rows = readSequenceGroup(files, rowRanges, 0, 6, 10);

        assertThat(rows.rowIds).containsExactly(1L, 5L);
        assertThat(rows.placeholderRowCount).isEqualTo(2);
        assertThat(rows.batchSizes).containsExactly(1, 2, 1);
    }

    @Test
    public void testBlobSequenceGroupReaderWithMultipleRangesInFileAndGap() throws Exception {
        DataFileMeta wideFile = blobFile("wide-file", 20, 31, 10);
        List<Range> wideFileRanges = ranges(9, 10, 19, 20, 25, 30, 35, 40, 43, 45, 48, 52, 55, 56);

        ReadResult wideFileRows =
                readSequenceGroup(Collections.singletonList(wideFile), wideFileRanges, 10, 60, 10);

        List<Long> wideFileActualRowIds = rowIdsInRanges(20, 50, wideFileRanges);
        assertThat(wideFileRows.rowIds).containsExactlyElementsOf(wideFileActualRowIds);
        assertThat(wideFileRows.placeholderRowCount)
                .isEqualTo(
                        rowIdsInRanges(10, 19, wideFileRanges).size()
                                + rowIdsInRanges(51, 60, wideFileRanges).size());
        assertThat(wideFileRows.batchSizes)
                .containsExactlyElementsOf(batchSizes(2, wideFileActualRowIds.size(), 1, 4));

        DataFileMeta firstFile = blobFile("first-file", 0, 11, 10);
        DataFileMeta secondFile = blobFile("second-file", 50, 11, 10);
        List<Range> gapRanges = ranges(0, 0, 9, 12, 25, 30, 35, 40, 43, 45, 48, 52, 58, 62);

        ReadResult gapRows =
                readSequenceGroup(Arrays.asList(firstFile, secondFile), gapRanges, 0, 62, 10);

        assertThat(gapRows.rowIds)
                .containsExactlyElementsOf(
                        concat(
                                rowIdsInRanges(0, 10, gapRanges),
                                rowIdsInRanges(50, 60, gapRanges)));
        assertThat(gapRows.placeholderRowCount)
                .isEqualTo(
                        rowIdsInRanges(11, 49, gapRanges).size()
                                + rowIdsInRanges(61, 62, gapRanges).size());
        assertThat(gapRows.batchSizes).containsExactly(1, 1, 1, 19, 1, 1, 1, 1, 1, 1, 2);
    }

    @Test
    public void testDisjointSequenceGroupsDoNotCreatePerGroupPlaceholders() throws Exception {
        List<DataFileMeta> files = new ArrayList<>();
        List<Long> expectedRowIds = new ArrayList<>();
        List<Long> expectedSequences = new ArrayList<>();
        for (int i = 0; i < 128; i++) {
            files.add(blobFile("file-" + i, i * 2, 2, i + 1));
            expectedRowIds.add((long) i * 2);
            expectedRowIds.add((long) i * 2 + 1);
            expectedSequences.add((long) i + 1);
            expectedSequences.add((long) i + 1);
        }
        Collections.reverse(files);
        List<Range> syntheticGaps = new ArrayList<>();
        ReadResult rows =
                ReadResult.read(
                        new BlobFallbackRecordReader(
                                files,
                                file -> oneRowPerBatchReader(file, fileRows(file, null)),
                                (reader, range) -> {
                                    syntheticGaps.add(range);
                                    return reader;
                                },
                                new Range(0, 255),
                                null,
                                READ_ROW_TYPE,
                                BLOB_INDEX,
                                false));

        assertThat(rows.rowIds).containsExactlyElementsOf(expectedRowIds);
        assertThat(rows.sequenceNumbers).containsExactlyElementsOf(expectedSequences);
        assertThat(rows.nullBlobRowCount).isZero();
        assertThat(syntheticGaps).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDisjointSequencesPreserveGapsAndPlaceholders(boolean keepPlaceholders)
            throws Exception {
        DataFileMeta first = blobFile("first", 1, 2, 7);
        DataFileMeta second = blobFile("second", 5, 2, 3);
        List<Range> selected = ranges(0, 2, 4, 7);
        ReadResult rows =
                ReadResult.read(
                        new BlobFallbackRecordReader(
                                Arrays.asList(second, first),
                                file ->
                                        oneRowPerBatchReader(
                                                file,
                                                fileRows(
                                                        file, selected, placeholderRows(first, 2))),
                                (reader, range) -> reader,
                                new Range(0, 7),
                                selected,
                                READ_ROW_TYPE,
                                BLOB_INDEX,
                                keepPlaceholders));

        assertThat(rows.rowIds).containsExactly(1L, 5L, 6L);
        assertThat(rows.sequenceNumbers).containsExactly(7L, 3L, 3L);
        if (keepPlaceholders) {
            assertThat(rows.placeholderRowCount).isEqualTo(4);
            assertThat(rows.nullBlobRowCount).isZero();
        } else {
            assertThat(rows.nullBlobRowIds).containsExactly(0L, 2L, 4L, 7L);
            assertThat(rows.nullBlobSequenceNumbers).containsOnly(-1L);
        }
    }

    @Test
    public void testBlobFallbackRecordReader() throws Exception {
        DataFileMeta newFile = blobFile("new-file", 0, 3, 2);
        DataFileMeta oldFile = blobFile("old-file", 0, 5, 1);

        ReadResult rows =
                readFallback(Arrays.asList(newFile, oldFile), null, placeholderRows(newFile, 1));

        assertThat(rows.rowIds).containsExactly(0L, 1L, 2L, 3L, 4L);
        assertThat(rows.sequenceNumbers).containsExactly(2L, 1L, 2L, 1L, 1L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testBlobFallbackRecordReaderSkipsStaleRecords(boolean padLostRows)
            throws Exception {
        DataFileMeta newFile = blobFile("new-file", 0, 3, 2);
        DataFileMeta oldFile = blobFile("old-file", 0, 3, 1);
        Map<String, ReadCounts> counts = new HashMap<>();

        ReadResult rows =
                ReadResult.read(
                        new BlobFallbackRecordReader(
                                Arrays.asList(newFile, oldFile),
                                file ->
                                        oneRowPerBatchReader(
                                                file,
                                                fileRows(file, null),
                                                counts.computeIfAbsent(
                                                        file.fileName(),
                                                        ignored -> new ReadCounts())),
                                (reader, range) -> reader,
                                enclosingRange(Arrays.asList(newFile, oldFile)),
                                null,
                                READ_ROW_TYPE,
                                BLOB_INDEX,
                                false,
                                padLostRows));

        assertThat(rows.sequenceNumbers).containsExactly(2L, 2L, 2L);
        assertThat(counts.get(newFile.fileName()).nextCount).isEqualTo(3);
        assertThat(counts.get(newFile.fileName()).skipCount).isZero();
        assertThat(counts.get(oldFile.fileName()).nextCount).isZero();
        assertThat(counts.get(oldFile.fileName()).skipCount).isEqualTo(3);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testBlobFallbackRecordReaderReadsOldRecordForPlaceholder(boolean padLostRows)
            throws Exception {
        DataFileMeta newFile = blobFile("new-file", 0, 3, 2);
        DataFileMeta oldFile = blobFile("old-file", 0, 3, 1);
        Map<String, ReadCounts> counts = new HashMap<>();

        ReadResult rows =
                ReadResult.read(
                        new BlobFallbackRecordReader(
                                Arrays.asList(newFile, oldFile),
                                file ->
                                        oneRowPerBatchReader(
                                                file,
                                                fileRows(file, null, placeholderRows(newFile, 1)),
                                                counts.computeIfAbsent(
                                                        file.fileName(),
                                                        ignored -> new ReadCounts())),
                                (reader, range) -> reader,
                                enclosingRange(Arrays.asList(newFile, oldFile)),
                                null,
                                READ_ROW_TYPE,
                                BLOB_INDEX,
                                false,
                                padLostRows));

        assertThat(rows.sequenceNumbers).containsExactly(2L, 1L, 2L);
        assertThat(counts.get(oldFile.fileName()).nextCount).isOne();
        assertThat(counts.get(oldFile.fileName()).skipCount).isEqualTo(2);
    }

    @Test
    public void testBlobFallbackRecordReaderDoesNotFallbackOnNull() throws Exception {
        DataFileMeta newFile = blobFile("new-file", 0, 3, 2);
        DataFileMeta oldFile = blobFile("old-file", 0, 3, 1);
        List<InternalRow> newRows = fileRows(newFile, null);
        ((GenericRow) newRows.get(1)).setField(BLOB_INDEX, null);
        Map<String, ReadCounts> counts = new HashMap<>();

        ReadResult rows =
                ReadResult.read(
                        new BlobFallbackRecordReader(
                                Arrays.asList(newFile, oldFile),
                                file ->
                                        oneRowPerBatchReader(
                                                file,
                                                file == newFile ? newRows : fileRows(file, null),
                                                counts.computeIfAbsent(
                                                        file.fileName(),
                                                        ignored -> new ReadCounts())),
                                (reader, range) -> reader,
                                enclosingRange(Arrays.asList(newFile, oldFile)),
                                null,
                                READ_ROW_TYPE,
                                BLOB_INDEX,
                                false));

        assertThat(rows.nullBlobRowIds).containsExactly(1L);
        assertThat(rows.nullBlobSequenceNumbers).containsExactly(2L);
        assertThat(counts.get(oldFile.fileName()).nextCount).isZero();
        assertThat(counts.get(oldFile.fileName()).skipCount).isEqualTo(3);
    }

    @Test
    public void testBlobFallbackRecordReaderFailsIfOldGroupEndsEarly() {
        DataFileMeta newFile = blobFile("new-file", 0, 3, 2);
        DataFileMeta oldFile = blobFile("old-file", 0, 3, 1);
        List<InternalRow> oldRows = fileRows(oldFile, null).subList(0, 2);

        assertThatThrownBy(
                        () ->
                                ReadResult.read(
                                        new BlobFallbackRecordReader(
                                                Arrays.asList(newFile, oldFile),
                                                file ->
                                                        oneRowPerBatchReader(
                                                                file,
                                                                file == oldFile
                                                                        ? oldRows
                                                                        : fileRows(file, null)),
                                                (reader, range) -> reader,
                                                enclosingRange(Arrays.asList(newFile, oldFile)),
                                                null,
                                                READ_ROW_TYPE,
                                                BLOB_INDEX,
                                                false)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("same number of records");
    }

    @Test
    public void testBlobFallbackRecordReaderFailsIfOldGroupHasExtraRecord() {
        DataFileMeta newFile = blobFile("new-file", 0, 3, 2);
        DataFileMeta oldFile = blobFile("old-file", 0, 3, 1);
        List<InternalRow> newRows = fileRows(newFile, null).subList(0, 2);

        assertThatThrownBy(
                        () ->
                                ReadResult.read(
                                        new BlobFallbackRecordReader(
                                                Arrays.asList(newFile, oldFile),
                                                file ->
                                                        oneRowPerBatchReader(
                                                                file,
                                                                file == newFile
                                                                        ? newRows
                                                                        : fileRows(file, null)),
                                                (reader, range) -> reader,
                                                enclosingRange(Arrays.asList(newFile, oldFile)),
                                                null,
                                                READ_ROW_TYPE,
                                                BLOB_INDEX,
                                                false)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("same number of records");
    }

    @Test
    public void testBlobFallbackRecordReaderReadsWidestVersionRange() throws Exception {
        DataFileMeta newFile = blobFile("new-file", 10, 2, 2);
        DataFileMeta oldFile = blobFile("old-file", 8, 6, 1);

        ReadResult rows =
                readFallback(Arrays.asList(newFile, oldFile), null, placeholderRows(newFile, 10));

        assertThat(rows.rowIds).containsExactly(8L, 9L, 10L, 11L, 12L, 13L);
        assertThat(rows.sequenceNumbers).containsExactly(1L, 1L, 1L, 2L, 1L, 1L);
    }

    @Test
    public void testBlobFallbackRecordReaderFillsLogicalRangeGapsWithNull() throws Exception {
        DataFileMeta file = blobFile("partial-file", 2, 2, 1);

        ReadResult rows =
                ReadResult.read(
                        new BlobFallbackRecordReader(
                                Collections.singletonList(file),
                                blobFile ->
                                        oneRowPerBatchReader(blobFile, fileRows(blobFile, null)),
                                (reader, range) -> reader,
                                new Range(0, 5),
                                null,
                                READ_ROW_TYPE,
                                BLOB_INDEX,
                                false));

        assertThat(rows.rowIds).containsExactly(2L, 3L);
        assertThat(rows.nullBlobRowIds).containsExactly(0L, 1L, 4L, 5L);
        assertThat(rows.nullBlobSequenceNumbers).containsOnly(-1L);
    }

    @Test
    public void testBlobFallbackRecordReaderClipsSpanningFileToLogicalRange() throws Exception {
        DataFileMeta file = blobFile("spanning-file", 5, 10, 1);
        List<Range> rowRanges = Collections.singletonList(new Range(5, 9));

        ReadResult rows =
                ReadResult.read(
                        new BlobFallbackRecordReader(
                                Collections.singletonList(file),
                                blobFile ->
                                        oneRowPerBatchReader(
                                                blobFile, fileRows(blobFile, rowRanges)),
                                (reader, range) -> reader,
                                new Range(5, 9),
                                rowRanges,
                                READ_ROW_TYPE,
                                BLOB_INDEX,
                                false));

        assertThat(rows.rowIds).containsExactly(5L, 6L, 7L, 8L, 9L);
        assertThat(rows.sequenceNumbers).containsOnly(1L);
        assertThat(rows.nullBlobRowIds).isEmpty();
    }

    @Test
    public void testBlobFallbackRecordReaderResolvesPlaceholderInSingleFullRangeGroup()
            throws Exception {
        DataFileMeta file = blobFile("single-full-range-file", 0, 3, 1);

        ReadResult rows =
                readFallback(Collections.singletonList(file), null, placeholderRows(file, 1));

        assertThat(rows.rowIds).containsExactly(0L, 2L);
        assertThat(rows.sequenceNumbers).containsExactly(1L, 1L);
        assertThat(rows.nullBlobRowIds).containsExactly(1L);
        assertThat(rows.nullBlobSequenceNumbers).containsExactly(-1L);
        assertThat(rows.placeholderRowCount).isZero();
    }

    @Test
    public void testBlobFallbackRecordReaderReturnsNullIfAllRowsArePlaceholders() throws Exception {
        DataFileMeta newFile = blobFile("new-placeholder-file", 0, 1, 2);
        DataFileMeta oldFile = blobFile("old-placeholder-file", 0, 1, 1);

        ReadResult rows =
                readFallback(
                        Arrays.asList(newFile, oldFile),
                        null,
                        placeholderRows(newFile, 0, oldFile, 0));

        assertThat(rows.rowIds).isEmpty();
        assertThat(rows.nullBlobRowIds).containsExactly(0L);
        assertThat(rows.nullBlobSequenceNumbers).containsExactly(-1L);
        assertThat(rows.nullBlobRowCount).isEqualTo(1);
        assertThat(rows.placeholderRowCount).isEqualTo(0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testUnresolvedPlaceholdersForAllBlobTypes(boolean keepPlaceholders)
            throws Exception {
        DataFileMeta file = blobFile("prefix-file", 1, 3, 2);
        Set<String> placeholders = placeholderRows(file, 2);
        for (RowType rowType :
                Arrays.asList(READ_ROW_TYPE, READ_ARRAY_ROW_TYPE, READ_MAP_ROW_TYPE)) {
            List<InternalRow> input =
                    rowType == READ_ARRAY_ROW_TYPE
                            ? arrayFileRows(file, placeholders)
                            : rowType == READ_MAP_ROW_TYPE
                                    ? mapFileRows(file, placeholders)
                                    : fileRows(file, null, placeholders);
            ((GenericRow) input.get(0)).setField(BLOB_INDEX, null);
            InternalRow.FieldGetter getter =
                    InternalRow.createFieldGetter(rowType.getTypeAt(BLOB_INDEX), BLOB_INDEX);
            List<Object> values = new ArrayList<>();
            List<Long> rowIds = new ArrayList<>();
            List<Long> sequenceNumbers = new ArrayList<>();
            try (RecordReader<InternalRow> reader =
                    new BlobFallbackRecordReader(
                            Collections.singletonList(file),
                            ignored -> oneRowPerBatchReader(file, input),
                            (recordReader, range) -> recordReader,
                            new Range(0, 4),
                            null,
                            rowType,
                            BLOB_INDEX,
                            keepPlaceholders)) {
                reader.forEachRemaining(
                        row -> {
                            values.add(getter.getFieldOrNull(row));
                            rowIds.add(row.getLong(1));
                            sequenceNumbers.add(row.getLong(2));
                        });
            }
            Object unresolved = keepPlaceholders ? getter.getFieldOrNull(input.get(1)) : null;
            assertThat(values)
                    .as(rowType.toString())
                    .containsExactly(
                            unresolved,
                            null,
                            unresolved,
                            getter.getFieldOrNull(input.get(2)),
                            unresolved);
            assertThat(rowIds).containsExactly(0L, 1L, 2L, 3L, 4L);
            assertThat(sequenceNumbers).containsExactly(-1L, 2L, -1L, 2L, -1L);
        }
    }

    @Test
    public void testBlobFallbackRecordReaderReturnsRowIdIfAllRowsArePlaceholders()
            throws Exception {
        DataFileMeta newFile = blobFile("new-placeholder-file", 0, 1, 2);
        DataFileMeta oldFile = blobFile("old-placeholder-file", 0, 1, 1);

        ReadResult rows =
                readFallback(
                        Arrays.asList(newFile, oldFile),
                        null,
                        placeholderRows(newFile, 0, oldFile, 0),
                        READ_ROW_TYPE_WITH_ROW_ID_ONLY);

        assertThat(rows.rowIds).isEmpty();
        assertThat(rows.nullBlobRowIds).containsExactly(0L);
        assertThat(rows.nullBlobSequenceNumbers).isEmpty();
        assertThat(rows.nullBlobRowCount).isEqualTo(1);
        assertThat(rows.placeholderRowCount).isEqualTo(0);
    }

    @Test
    public void testBlobFallbackRecordReaderReturnsSequenceIfAllRowsArePlaceholders()
            throws Exception {
        DataFileMeta newFile = blobFile("new-placeholder-file", 0, 1, 2);
        DataFileMeta oldFile = blobFile("old-placeholder-file", 0, 1, 1);

        ReadResult rows =
                readFallback(
                        Arrays.asList(newFile, oldFile),
                        null,
                        placeholderRows(newFile, 0, oldFile, 0),
                        READ_ROW_TYPE_WITH_SEQUENCE_ONLY);

        assertThat(rows.rowIds).isEmpty();
        assertThat(rows.nullBlobRowIds).isEmpty();
        assertThat(rows.nullBlobSequenceNumbers).containsExactly(-1L);
        assertThat(rows.nullBlobRowCount).isEqualTo(1);
        assertThat(rows.placeholderRowCount).isEqualTo(0);
    }

    @Test
    public void testBlobFallbackRecordReaderWithRowRanges() throws Exception {
        DataFileMeta oldFile = blobFile("old-file", 20, 26, 1);
        DataFileMeta newFile1 = blobFile("new-file-1", 20, 11, 2);
        DataFileMeta newFile2 = blobFile("new-file-2", 40, 6, 2);
        List<Range> rowRanges = ranges(15, 20, 25, 26, 29, 33, 35, 41);

        ReadResult rows =
                readFallback(
                        Arrays.asList(newFile2, oldFile, newFile1),
                        rowRanges,
                        Collections.emptySet());

        assertThat(rows.rowIds)
                .containsExactly(
                        20L, 25L, 26L, 29L, 30L, 31L, 32L, 33L, 35L, 36L, 37L, 38L, 39L, 40L, 41L);
        assertThat(rows.sequenceNumbers)
                .containsExactly(2L, 2L, 2L, 2L, 2L, 1L, 1L, 1L, 1L, 1L, 1L, 1L, 1L, 2L, 2L);
    }

    @Test
    public void testBlobFallbackRecordReaderAppliesDeletionVectorToPlaceholderGaps()
            throws Exception {
        DataFileMeta oldFile = blobFile("old-file", 0, 6, 1);
        DataFileMeta newFile = blobFile("new-file", 0, 3, 2);
        BitmapDeletionVector deletionVector = new BitmapDeletionVector();
        deletionVector.delete(4);

        ReadResult rows =
                ReadResult.read(
                        new BlobFallbackRecordReader(
                                Arrays.asList(newFile, oldFile),
                                file ->
                                        new ApplyDeletionVectorReader(
                                                oneRowPerBatchReader(
                                                        file,
                                                        fileRows(
                                                                file,
                                                                null,
                                                                placeholderRows(newFile, 1))),
                                                deletionVector,
                                                file.nonNullFirstRowId()),
                                (reader, range) ->
                                        new ApplyDeletionVectorReader(
                                                reader, deletionVector, range.from),
                                enclosingRange(Arrays.asList(newFile, oldFile)),
                                null,
                                READ_ROW_TYPE,
                                BLOB_INDEX,
                                false));

        assertThat(rows.rowIds).containsExactly(0L, 1L, 2L, 3L, 5L);
        assertThat(rows.sequenceNumbers).containsExactly(2L, 1L, 2L, 1L, 1L);
    }

    @Test
    public void testArrayBlobFallbackRecordReader() throws Exception {
        DataFileMeta newFile = blobFile("new-array-file", 0, 3, 2);
        DataFileMeta oldFile = blobFile("old-array-file", 0, 5, 1);
        Set<String> placeholderRows = placeholderRows(newFile, 1);

        try (RecordReader<InternalRow> reader =
                new BlobFallbackRecordReader(
                        Arrays.asList(newFile, oldFile),
                        file -> oneRowPerBatchReader(file, arrayFileRows(file, placeholderRows)),
                        (placeholderReader, range) -> placeholderReader,
                        enclosingRange(Arrays.asList(newFile, oldFile)),
                        null,
                        READ_ARRAY_ROW_TYPE,
                        BLOB_INDEX,
                        false)) {
            List<Long> rowIds = new ArrayList<>();
            List<Long> sequenceNumbers = new ArrayList<>();

            RecordIterator<InternalRow> batch;
            while ((batch = reader.readBatch()) != null) {
                InternalRow row;
                while ((row = batch.next()) != null) {
                    InternalArray array = row.getArray(BLOB_INDEX);
                    assertThat(array).isNotSameAs(BlobArrayPlaceholder.INSTANCE);
                    rowIds.add(row.getLong(1));
                    sequenceNumbers.add(row.getLong(2));
                }
                batch.releaseBatch();
            }

            assertThat(rowIds).containsExactly(0L, 1L, 2L, 3L, 4L);
            assertThat(sequenceNumbers).containsExactly(2L, 1L, 2L, 1L, 1L);
        }
    }

    @Test
    public void testMapBlobFallbackRecordReader() throws Exception {
        DataFileMeta newFile = blobFile("new-map-file", 0, 3, 2);
        DataFileMeta oldFile = blobFile("old-map-file", 0, 5, 1);
        Set<String> placeholderRows = placeholderRows(newFile, 1);

        try (RecordReader<InternalRow> reader =
                new BlobFallbackRecordReader(
                        Arrays.asList(newFile, oldFile),
                        file -> oneRowPerBatchReader(file, mapFileRows(file, placeholderRows)),
                        (placeholderReader, range) -> placeholderReader,
                        enclosingRange(Arrays.asList(newFile, oldFile)),
                        null,
                        READ_MAP_ROW_TYPE,
                        BLOB_INDEX,
                        false)) {
            List<Long> rowIds = new ArrayList<>();
            List<Long> sequenceNumbers = new ArrayList<>();

            RecordIterator<InternalRow> batch;
            while ((batch = reader.readBatch()) != null) {
                InternalRow row;
                while ((row = batch.next()) != null) {
                    InternalMap map = row.getMap(BLOB_INDEX);
                    assertThat(map).isNotSameAs(BlobMapPlaceholder.INSTANCE);
                    rowIds.add(row.getLong(1));
                    sequenceNumbers.add(row.getLong(2));
                }
                batch.releaseBatch();
            }

            assertThat(rowIds).containsExactly(0L, 1L, 2L, 3L, 4L);
            assertThat(sequenceNumbers).containsExactly(2L, 1L, 2L, 1L, 1L);
        }
    }

    @Test
    public void testBlobFallbackRecordReaderPadsSkippedGroupFile() throws Exception {
        DataFileMeta oldFile = blobFile("old-file", 0, 4, 1);
        DataFileMeta newFile = blobFile("new-file", 1, 2, 2);

        // Newer file skipped (empty reader): its rows 1 and 2 are dropped instead of falling back,
        // and the newer group's gaps at 0 and 3 still resolve to the older file.
        ReadResult newerSkipped =
                ReadResult.read(
                        new BlobFallbackRecordReader(
                                Arrays.asList(newFile, oldFile),
                                file ->
                                        file == newFile
                                                ? new EmptyFileRecordReader<>()
                                                : oneRowPerBatchReader(
                                                        file,
                                                        fileRows(
                                                                file,
                                                                null,
                                                                Collections.emptySet())),
                                (reader, range) -> reader,
                                enclosingRange(Arrays.asList(newFile, oldFile)),
                                null,
                                READ_ROW_TYPE,
                                BLOB_INDEX,
                                false,
                                true),
                        READ_ROW_TYPE);
        assertThat(newerSkipped.rowIds).containsExactly(0L, 3L);
        assertThat(newerSkipped.sequenceNumbers).containsExactly(1L, 1L);
        assertThat(newerSkipped.nullBlobRowCount).isZero();

        // Older full-range file skipped: rows 0 and 3 only had a version there, so they are dropped
        // rather than read as NULL.
        ReadResult olderSkipped =
                ReadResult.read(
                        new BlobFallbackRecordReader(
                                Arrays.asList(newFile, oldFile),
                                file ->
                                        file == oldFile
                                                ? new EmptyFileRecordReader<>()
                                                : oneRowPerBatchReader(
                                                        file,
                                                        fileRows(
                                                                file,
                                                                null,
                                                                Collections.emptySet())),
                                (reader, range) -> reader,
                                enclosingRange(Arrays.asList(newFile, oldFile)),
                                null,
                                READ_ROW_TYPE,
                                BLOB_INDEX,
                                false,
                                true),
                        READ_ROW_TYPE);
        assertThat(olderSkipped.rowIds).containsExactly(1L, 2L);
        assertThat(olderSkipped.sequenceNumbers).containsExactly(2L, 2L);
        assertThat(olderSkipped.nullBlobRowCount).isZero();
        assertThat(olderSkipped.placeholderRowCount).isZero();

        // Newer full-range file skipped: every row's newest version is lost.
        DataFileMeta newFullFile = blobFile("new-full-file", 0, 4, 2);
        ReadResult newerFullSkipped =
                ReadResult.read(
                        new BlobFallbackRecordReader(
                                Arrays.asList(newFullFile, oldFile),
                                file ->
                                        file == newFullFile
                                                ? new EmptyFileRecordReader<>()
                                                : oneRowPerBatchReader(
                                                        file,
                                                        fileRows(
                                                                file,
                                                                null,
                                                                Collections.emptySet())),
                                (reader, range) -> reader,
                                enclosingRange(Arrays.asList(newFullFile, oldFile)),
                                null,
                                READ_ROW_TYPE,
                                BLOB_INDEX,
                                false,
                                true),
                        READ_ROW_TYPE);
        assertThat(newerFullSkipped.rowIds).isEmpty();
        assertThat(newerFullSkipped.nullBlobRowCount).isZero();
        assertThat(newerFullSkipped.placeholderRowCount).isZero();
    }

    @Test
    public void testBlobFallbackRecordReaderDropsRowsOfCorruptTail() throws Exception {
        DataFileMeta newFile = blobFile("new-file", 0, 3, 2);
        DataFileMeta oldFile = blobFile("old-file", 0, 3, 1);
        Map<String, ReadCounts> counts = new HashMap<>();

        // The newer file is corrupt after its first row, so rows 1 and 2 are dropped and the older
        // file is only skipped.
        ReadResult rows =
                ReadResult.read(
                        new BlobFallbackRecordReader(
                                Arrays.asList(newFile, oldFile),
                                file -> {
                                    List<InternalRow> fileRows = fileRows(file, null);
                                    return oneRowPerBatchReader(
                                            file,
                                            file == newFile ? fileRows.subList(0, 1) : fileRows,
                                            counts.computeIfAbsent(
                                                    file.fileName(), ignored -> new ReadCounts()));
                                },
                                (reader, range) -> reader,
                                enclosingRange(Arrays.asList(newFile, oldFile)),
                                null,
                                READ_ROW_TYPE,
                                BLOB_INDEX,
                                false,
                                true));

        assertThat(rows.rowIds).containsExactly(0L);
        assertThat(rows.sequenceNumbers).containsExactly(2L);
        assertThat(rows.nullBlobRowCount).isZero();
        assertThat(counts.get(oldFile.fileName()).nextCount).isZero();
        assertThat(counts.get(oldFile.fileName()).skipCount).isEqualTo(3);
    }

    @Test
    public void testBlobFallbackRecordReaderPadsCorruptTailWithDeletionVectorAndRowRanges()
            throws Exception {
        DataFileMeta newFile = blobFile("new-file", 0, 4, 2);
        DataFileMeta oldFile = blobFile("old-file", 0, 8, 1);
        List<Range> rowRanges = ranges(0, 2, 4, 5, 7, 7);
        BitmapDeletionVector deletionVector = new BitmapDeletionVector();
        deletionVector.delete(2);
        deletionVector.delete(5);

        // The newer file is corrupt after row 0. Its padding over rows 1 to 3 must skip deleted
        // row 2 and unselected row 3, and its gap over rows 4 to 7 must skip deleted row 5 and
        // unselected row 6, so both groups stay aligned: row 1 is dropped, rows 4 and 7 come from
        // the older file.
        ReadResult rows =
                ReadResult.read(
                        new BlobFallbackRecordReader(
                                Arrays.asList(newFile, oldFile),
                                file -> {
                                    List<InternalRow> fileRows = fileRows(file, rowRanges);
                                    return new ApplyDeletionVectorReader(
                                            oneRowPerBatchReader(
                                                    file,
                                                    file == newFile
                                                            ? fileRows.subList(0, 1)
                                                            : fileRows),
                                            deletionVector,
                                            file.nonNullFirstRowId());
                                },
                                (reader, range) ->
                                        new ApplyDeletionVectorReader(
                                                reader, deletionVector, range.from),
                                enclosingRange(Arrays.asList(newFile, oldFile)),
                                rowRanges,
                                READ_ROW_TYPE,
                                BLOB_INDEX,
                                false,
                                true));

        assertThat(rows.rowIds).containsExactly(0L, 4L, 7L);
        assertThat(rows.sequenceNumbers).containsExactly(2L, 1L, 1L);
        assertThat(rows.nullBlobRowCount).isZero();
    }

    private static Range enclosingRange(List<DataFileMeta> files) {
        return new Range(
                files.stream().mapToLong(DataFileMeta::nonNullFirstRowId).min().getAsLong(),
                files.stream().mapToLong(file -> file.nonNullRowIdRange().to).max().getAsLong());
    }

    private static ReadResult readFallback(
            List<DataFileMeta> files, List<Range> rowRanges, Set<String> placeholderRows)
            throws Exception {
        return readFallback(files, rowRanges, placeholderRows, READ_ROW_TYPE);
    }

    private static ReadResult readFallback(
            List<DataFileMeta> files,
            List<Range> rowRanges,
            Set<String> placeholderRows,
            RowType readRowType)
            throws Exception {
        return ReadResult.read(
                new BlobFallbackRecordReader(
                        files,
                        file ->
                                oneRowPerBatchReader(
                                        file, fileRows(file, rowRanges, placeholderRows)),
                        (reader, range) -> reader,
                        enclosingRange(files),
                        rowRanges,
                        readRowType,
                        BLOB_INDEX,
                        false),
                readRowType);
    }

    private static ReadResult readSequenceGroup(
            List<DataFileMeta> files,
            List<Range> rowRanges,
            long firstRowId,
            long lastRowId,
            long sequenceNumber)
            throws Exception {
        return ReadResult.read(
                new BlobSequenceGroupRecordReader(
                        sequenceNumber,
                        files,
                        file -> oneRowPerBatchReader(file, fileRows(file, rowRanges)),
                        (reader, range) -> reader,
                        rowRanges,
                        READ_ROW_TYPE,
                        BLOB_INDEX,
                        firstRowId,
                        lastRowId),
                READ_ROW_TYPE);
    }

    private static DataFileMeta blobFile(
            String fileName, long firstRowId, long rowCount, long maxSequenceNumber) {
        return DataFileMeta.create(
                fileName + ".blob",
                rowCount,
                rowCount,
                DataFileMeta.EMPTY_MIN_KEY,
                DataFileMeta.EMPTY_MAX_KEY,
                SimpleStats.EMPTY_STATS,
                SimpleStats.EMPTY_STATS,
                0,
                maxSequenceNumber,
                0L,
                DataFileMeta.DUMMY_LEVEL,
                Collections.emptyList(),
                Timestamp.fromEpochMillis(System.currentTimeMillis()),
                rowCount,
                null,
                FileSource.APPEND,
                null,
                null,
                firstRowId,
                Arrays.asList(BLOB_FIELD),
                null);
    }

    private static List<Range> ranges(long... bounds) {
        if (bounds.length % 2 != 0) {
            throw new IllegalArgumentException("Range bounds should be paired.");
        }

        List<Range> ranges = new ArrayList<>();
        for (int i = 0; i < bounds.length; i += 2) {
            ranges.add(new Range(bounds[i], bounds[i + 1]));
        }
        return ranges;
    }

    private static List<InternalRow> fileRows(DataFileMeta file, List<Range> rowRanges) {
        return fileRows(file, rowRanges, Collections.emptySet());
    }

    private static List<InternalRow> fileRows(
            DataFileMeta file, List<Range> rowRanges, Set<String> placeholderRows) {
        List<InternalRow> rows = new ArrayList<>();
        long lastRowId = file.nonNullFirstRowId() + file.rowCount() - 1;
        for (long rowId = file.nonNullFirstRowId(); rowId <= lastRowId; rowId++) {
            if (selected(rowId, rowRanges)) {
                rows.add(
                        blobRow(
                                rowId,
                                file.maxSequenceNumber(),
                                placeholderRows.contains(rowKey(file, rowId))));
            }
        }
        return rows;
    }

    private static List<InternalRow> arrayFileRows(DataFileMeta file, Set<String> placeholderRows) {
        List<InternalRow> rows = new ArrayList<>();
        long lastRowId = file.nonNullFirstRowId() + file.rowCount() - 1;
        for (long rowId = file.nonNullFirstRowId(); rowId <= lastRowId; rowId++) {
            rows.add(
                    arrayBlobRow(
                            rowId,
                            file.maxSequenceNumber(),
                            placeholderRows.contains(rowKey(file, rowId))));
        }
        return rows;
    }

    private static List<InternalRow> mapFileRows(DataFileMeta file, Set<String> placeholderRows) {
        List<InternalRow> rows = new ArrayList<>();
        long lastRowId = file.nonNullFirstRowId() + file.rowCount() - 1;
        for (long rowId = file.nonNullFirstRowId(); rowId <= lastRowId; rowId++) {
            rows.add(
                    mapBlobRow(
                            rowId,
                            file.maxSequenceNumber(),
                            placeholderRows.contains(rowKey(file, rowId))));
        }
        return rows;
    }

    private static boolean selected(long rowId, List<Range> rowRanges) {
        if (rowRanges == null) {
            return true;
        }
        for (Range range : rowRanges) {
            if (rowId < range.from) {
                return false;
            }
            if (rowId <= range.to) {
                return true;
            }
        }
        return false;
    }

    private static List<Long> rowIdsInRanges(long firstRowId, long lastRowId, List<Range> ranges) {
        List<Long> rowIds = new ArrayList<>();
        for (long rowId = firstRowId; rowId <= lastRowId; rowId++) {
            if (selected(rowId, ranges)) {
                rowIds.add(rowId);
            }
        }
        return rowIds;
    }

    private static List<Long> concat(List<Long> first, List<Long> second) {
        List<Long> all = new ArrayList<>(first);
        all.addAll(second);
        return all;
    }

    private static List<Integer> batchSizes(
            int firstBatchSize, int repeatedBatchCount, int repeatedBatchSize, int lastBatchSize) {
        List<Integer> batchSizes = new ArrayList<>();
        batchSizes.add(firstBatchSize);
        for (int i = 0; i < repeatedBatchCount; i++) {
            batchSizes.add(repeatedBatchSize);
        }
        batchSizes.add(lastBatchSize);
        return batchSizes;
    }

    private static Set<String> placeholderRows(DataFileMeta file, long rowId) {
        Set<String> keys = new HashSet<>();
        keys.add(rowKey(file, rowId));
        return keys;
    }

    private static Set<String> placeholderRows(
            DataFileMeta firstFile, long firstRowId, DataFileMeta secondFile, long secondRowId) {
        Set<String> keys = placeholderRows(firstFile, firstRowId);
        keys.add(rowKey(secondFile, secondRowId));
        return keys;
    }

    private static String rowKey(DataFileMeta file, long rowId) {
        return file.fileName() + "#" + rowId;
    }

    private static InternalRow blobRow(long rowId, long sequenceNumber, boolean placeholder) {
        GenericRow row = new GenericRow(3);
        row.setField(
                BLOB_INDEX,
                placeholder ? BlobPlaceholder.INSTANCE : new BlobData(new byte[] {(byte) rowId}));
        row.setField(1, rowId);
        row.setField(2, sequenceNumber);
        return row;
    }

    private static InternalRow arrayBlobRow(long rowId, long sequenceNumber, boolean placeholder) {
        GenericRow row = new GenericRow(3);
        row.setField(
                BLOB_INDEX,
                placeholder
                        ? BlobArrayPlaceholder.INSTANCE
                        : new GenericArray(new Object[] {new BlobData(new byte[] {(byte) rowId})}));
        row.setField(1, rowId);
        row.setField(2, sequenceNumber);
        return row;
    }

    private static InternalRow mapBlobRow(long rowId, long sequenceNumber, boolean placeholder) {
        GenericRow row = new GenericRow(3);
        Map<BinaryString, BlobData> values = new LinkedHashMap<>();
        values.put(BinaryString.fromString("key"), new BlobData(new byte[] {(byte) rowId}));
        row.setField(
                BLOB_INDEX, placeholder ? BlobMapPlaceholder.INSTANCE : new GenericMap(values));
        row.setField(1, rowId);
        row.setField(2, sequenceNumber);
        return row;
    }

    private static FileRecordReader<InternalRow> oneRowPerBatchReader(
            DataFileMeta file, List<InternalRow> rows) {
        return oneRowPerBatchReader(file, rows, new ReadCounts());
    }

    private static FileRecordReader<InternalRow> oneRowPerBatchReader(
            DataFileMeta file, List<InternalRow> rows, ReadCounts counts) {
        return new FileRecordReader<InternalRow>() {

            int index;
            long returnedPosition = -1L;

            @Override
            public FileRecordIterator<InternalRow> readBatch() {
                if (index >= rows.size()) {
                    return null;
                }
                InternalRow row = rows.get(index++);
                return new FileRecordIterator<InternalRow>() {

                    boolean returned;

                    @Override
                    public long returnedPosition() {
                        return returnedPosition;
                    }

                    @Override
                    public Path filePath() {
                        return new Path(file.fileName());
                    }

                    @Override
                    public InternalRow next() {
                        if (returned) {
                            return null;
                        }
                        returned = true;
                        returnedPosition = row.getLong(1) - file.nonNullFirstRowId();
                        counts.nextCount++;
                        return row;
                    }

                    @Override
                    public boolean skip() {
                        if (returned) {
                            return false;
                        }
                        returned = true;
                        returnedPosition = row.getLong(1) - file.nonNullFirstRowId();
                        counts.skipCount++;
                        return true;
                    }

                    @Override
                    public void releaseBatch() {}
                };
            }

            @Override
            public void close() {}
        };
    }

    private static class ReadCounts {
        private int nextCount;
        private int skipCount;
    }

    private static class ReadResult {
        final List<Long> rowIds = new ArrayList<>();
        final List<Long> sequenceNumbers = new ArrayList<>();
        final List<Long> nullBlobRowIds = new ArrayList<>();
        final List<Long> nullBlobSequenceNumbers = new ArrayList<>();
        final List<Integer> batchSizes = new ArrayList<>();
        int placeholderRowCount;
        int nullBlobRowCount;

        static ReadResult read(RecordReader<InternalRow> reader) throws Exception {
            return read(reader, READ_ROW_TYPE);
        }

        static ReadResult read(RecordReader<InternalRow> reader, RowType readRowType)
                throws Exception {
            try {
                ReadResult result = new ReadResult(readRowType);
                RecordIterator<InternalRow> batch;
                while ((batch = reader.readBatch()) != null) {
                    int batchSize = 0;
                    InternalRow row;
                    while ((row = batch.next()) != null) {
                        result.add(row);
                        batchSize++;
                    }
                    batch.releaseBatch();
                    result.batchSizes.add(batchSize);
                }
                return result;
            } finally {
                reader.close();
            }
        }

        private final int rowIdIndex;
        private final int seqNumIndex;

        private ReadResult(RowType readRowType) {
            this.rowIdIndex = readRowType.getFieldIndex(SpecialFields.ROW_ID.name());
            this.seqNumIndex = readRowType.getFieldIndex(SpecialFields.SEQUENCE_NUMBER.name());
        }

        private void add(InternalRow row) {
            if (row.isNullAt(BLOB_INDEX)) {
                nullBlobRowCount++;
                if (rowIdIndex >= 0) {
                    nullBlobRowIds.add(row.getLong(rowIdIndex));
                }
                if (seqNumIndex >= 0) {
                    nullBlobSequenceNumbers.add(row.getLong(seqNumIndex));
                }
            } else if (row.getBlob(BLOB_INDEX) == BlobPlaceholder.INSTANCE) {
                placeholderRowCount++;
            } else {
                if (rowIdIndex >= 0) {
                    rowIds.add(row.getLong(rowIdIndex));
                }
                if (seqNumIndex >= 0) {
                    sequenceNumbers.add(row.getLong(seqNumIndex));
                }
            }
        }
    }
}
