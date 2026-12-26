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

package org.apache.paimon.append;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactCoordinator;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactTask;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactionCommitPreparation;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.BlobPlaceholder;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.DeletionVectorsIndexFile;
import org.apache.paimon.format.UnloadableFormatFactory;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.DataEvolutionSplitRead;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.DataEvolutionTestBase;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.utils.DataEvolutionUtils.retrieveAnchorFile;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for table with vector-store and data evolution. */
public class VectorStoreTableTest extends DataEvolutionTestBase {

    private static final int VECTOR_DIM = 12;

    private final AtomicInteger uniqueIdGen = new AtomicInteger(0);
    private final Map<Integer, InternalRow> rowsWritten = new HashMap<>();

    @ParameterizedTest
    @ValueSource(strings = {"json", "parquet"})
    public void testVectorRowIdsAfterNormalOnlyFiles(String format) throws Exception {
        catalog.createTable(
                identifier(),
                vectorSchema(format).option(CoreOptions.TARGET_FILE_ROW_NUM.key(), "1").build(),
                false);
        FileStoreTable table = getTableDefault();
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        List<CommitMessage> messages = new ArrayList<>();
        try (BatchTableWrite normalWrite =
                        builder.newWrite()
                                .withWriteType(
                                        table.rowType().project(Collections.singletonList("id")));
                BatchTableWrite vectorWrite = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            normalWrite.write(GenericRow.of(0));
            normalWrite.write(GenericRow.of(1));
            vectorWrite.write(GenericRow.of(2, vector(22)));
            vectorWrite.write(GenericRow.of(3, vector(33)));
            messages.addAll(normalWrite.prepareCommit());
            messages.addAll(vectorWrite.prepareCommit());
            commit.commit(messages);
        }
        List<InternalRow> rows = read(getTableDefault());
        rows.sort(Comparator.comparingInt(row -> row.getInt(0)));
        assertThat(rows).extracting(row -> row.getInt(0)).containsExactly(0, 1, 2, 3);
        assertThat(rows)
                .extracting(row -> row.isNullAt(1) ? null : row.getVector(1).toFloatArray()[0])
                .containsExactly(null, null, 22F, 33F);
    }

    @Test
    public void testVectorFieldNameWithLeadingSpace() throws Exception {
        // Existing tables may name a vector field " embedding_v2" and list it as "embedding,
        // embedding_v2", so the exact name must win over its trimmed form.
        Schema schema =
                vectorSchema("json")
                        .column(" embedding_v2", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .option(CoreOptions.VECTOR_FIELD.key(), "embedding, embedding_v2")
                        .build();
        catalog.createTable(identifier(), schema, false);
        write(getTableDefault(), GenericRow.of(0, vector(1), vector(2)));

        List<InternalRow> rows = read(getTableDefault());
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getVector(2).toFloatArray()[0]).isEqualTo(2F);
    }

    @Test
    public void testVectorFieldWithSpacesAfterAddingSimilarColumn() throws Exception {
        Schema schema =
                vectorSchema("json")
                        .column("embedding_v2", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .option(CoreOptions.VECTOR_FIELD.key(), "embedding, embedding_v2")
                        .build();
        catalog.createTable(identifier(), schema, false);
        assertThat(getTableDefault().options())
                .containsEntry(CoreOptions.VECTOR_FIELD.key(), "embedding,embedding_v2");

        // A new string field named " embedding_v2" must not become one of the vector fields.
        catalog.alterTable(
                identifier(), SchemaChange.addColumn(" embedding_v2", DataTypes.STRING()), false);
        write(
                getTableDefault(),
                GenericRow.of(0, vector(1), vector(2), BinaryString.fromString("text")));

        List<InternalRow> rows = read(getTableDefault());
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getString(3).toString()).isEqualTo("text");
    }

    @Test
    public void testPartialUpdateOfSharedVectorFile() throws Exception {
        Schema schema =
                vectorSchema("json")
                        .column("embedding_v2", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .build();
        catalog.createTable(identifier(), schema, false);
        BinaryVector original = vector(1);
        BinaryVector updated = vector(2);
        write(
                getTableDefault(),
                GenericRow.of(0, original, null),
                GenericRow.of(1, original, original));

        List<DataFileMeta> vectorFiles =
                getTableDefault().store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .filter(file -> file.fileName().contains(".vector."))
                        .collect(Collectors.toList());
        assertThat(vectorFiles.size()).isEqualTo(1);
        assertThat(vectorFiles.get(0).writeCols())
                .isEqualTo(Arrays.asList("embedding", "embedding_v2"));

        updateVectors(
                0,
                Collections.singletonList("embedding_v2"),
                GenericRow.of(updated),
                GenericRow.of((Object) null));

        List<InternalRow> actual = read(getTableDefault());
        assertThat(actual).extracting(row -> row.getInt(0)).containsExactly(0, 1);
        actual.forEach(
                row ->
                        assertThat(row.getVector(1).toFloatArray())
                                .isEqualTo(original.toFloatArray()));
        assertThat(actual.get(0).getVector(2).toFloatArray()).isEqualTo(updated.toFloatArray());
        assertThat(actual.get(1).isNullAt(2)).isTrue();

        List<InternalRow> projected = read(getTableDefault(), new int[] {2});
        assertThat(projected.size()).isEqualTo(2);
        assertThat(projected.get(0).getVector(0).toFloatArray()).isEqualTo(updated.toFloatArray());
        assertThat(projected.get(1).isNullAt(0)).isTrue();

        Table historical =
                getTableDefault()
                        .copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"));
        List<InternalRow> beforeUpdate = read(historical);
        assertThat(beforeUpdate.size()).isEqualTo(2);
        assertThat(beforeUpdate.get(0).isNullAt(2)).isTrue();
        assertThat(beforeUpdate.get(1).getVector(2).toFloatArray())
                .isEqualTo(original.toFloatArray());
    }

    @ParameterizedTest
    @ValueSource(strings = {"json", "parquet"})
    public void testPartialUpdateAcrossCompactedRanges(String format) throws Exception {
        catalog.createTable(
                identifier(),
                vectorSchema(format)
                        .column("embedding_v2", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .build(),
                false);
        write(
                getTableDefault(),
                GenericRow.of(0, vector(1), vector(10)),
                GenericRow.of(1, vector(1), vector(10)));
        write(
                getTableDefault(),
                GenericRow.of(2, vector(1), vector(10)),
                GenericRow.of(3, vector(1), vector(10)));
        updateVectors(
                2,
                Collections.singletonList("embedding_v2"),
                GenericRow.of(vector(100)),
                GenericRow.of(vector(100)));
        updateVectors(
                2,
                Arrays.asList("embedding", "embedding_v2"),
                GenericRow.of(vector(2), vector(200)),
                GenericRow.of(vector(2), vector(200)));
        updateVectors(
                0,
                Collections.singletonList("embedding_v2"),
                GenericRow.of(vector(300)),
                GenericRow.of(vector(300)));
        compactVectorTable();
        catalog.alterTable(
                identifier(),
                Collections.singletonList(
                        SchemaChange.renameColumn("embedding_v2", "query_embedding")),
                false);

        // The single-column file wins for rows 0-1, but the shared file wins for rows 2-3.
        // Sorting whole column groups by their maximum sequence would return 100 for rows 2-3.
        List<InternalRow> rows = read(getTableDefault());
        assertThat(rows).extracting(row -> row.getInt(0)).containsExactly(0, 1, 2, 3);
        assertThat(rows)
                .extracting(row -> row.getVector(1).toFloatArray()[0])
                .containsExactly(1F, 1F, 2F, 2F);
        assertThat(rows)
                .extracting(row -> row.getVector(2).toFloatArray()[0])
                .containsExactly(300F, 300F, 200F, 200F);
        assertThat(read(getTableDefault(), new int[] {2}))
                .extracting(row -> row.getVector(0).toFloatArray()[0])
                .containsExactly(300F, 300F, 200F, 200F);
        assertThat(read(getTableDefault(), new int[] {1}))
                .extracting(row -> row.getVector(0).toFloatArray()[0])
                .containsExactly(1F, 1F, 2F, 2F);

        ReadBuilder builder =
                getTableDefault()
                        .newReadBuilder()
                        .withProjection(new int[] {2})
                        .withRowRanges(Arrays.asList(new Range(1, 1), new Range(2, 2)));
        List<Float> selected = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().createReader(builder.newScan().plan())) {
            reader.forEachRemaining(row -> selected.add(row.getVector(0).toFloatArray()[0]));
        }
        assertThat(selected).containsExactly(300F, 200F);
    }

    @Test
    public void testPartialUpdateWithMissingVectorRange() throws Exception {
        catalog.createTable(
                identifier(),
                vectorSchema("json")
                        // Keep the normal anchor when pruning columns to preserve missing rows.
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .build(),
                false);
        write(getTableDefault(), GenericRow.of(0, vector(1)), GenericRow.of(1, vector(1)));
        catalog.alterTable(
                identifier(),
                Collections.singletonList(
                        SchemaChange.addColumn(
                                "embedding_v2", DataTypes.VECTOR(2, DataTypes.FLOAT()))),
                false);
        write(
                getTableDefault(),
                GenericRow.of(2, vector(1), vector(10)),
                GenericRow.of(3, vector(1), vector(10)));
        updateVectors(
                2,
                Collections.singletonList("embedding_v2"),
                GenericRow.of(vector(200)),
                GenericRow.of(vector(200)));
        compactVectorTable();

        ReadBuilder builder = getTableDefault().newReadBuilder().withProjection(new int[] {2});
        List<Split> splits = builder.newScan().plan().splits();
        assertThat(splits).hasSize(1);
        DataSplit split = (DataSplit) splits.get(0);
        assertThat(readVectorValues(builder.newRead().createReader(split)))
                .containsExactly(null, null, 200F, 200F);
        assertThat(
                        readVectorValues(
                                builder.newRead()
                                        .createReader(
                                                new IndexedSplit(
                                                        split,
                                                        Arrays.asList(
                                                                new Range(1, 1), new Range(3, 3)),
                                                        null))))
                .containsExactly(null, 200F);

        // Delete a row from both the missing and populated vector ranges.
        DeletionVector deletionVector = new BitmapDeletionVector();
        deletionVector.delete(0);
        deletionVector.delete(2);
        DeletionVectorsIndexFile indexFile =
                getTableDefault()
                        .store()
                        .newIndexFileHandler()
                        .dvIndex(split.partition(), split.bucket());
        String anchor = retrieveAnchorFile(split.dataFiles(), Function.identity()).fileName();
        Map<String, DeletionFile> deletionFiles =
                indexFile.toDeletionFiles(
                        Collections.singletonList(
                                indexFile.writeSingleFile(
                                        Collections.singletonMap(anchor, deletionVector))));
        DataSplit deletedSplit =
                DataSplit.builder()
                        .withPartition(split.partition())
                        .withBucket(split.bucket())
                        .withBucketPath(split.bucketPath())
                        .withDataFiles(split.dataFiles())
                        .withDataDeletionFiles(
                                split.dataFiles().stream()
                                        .map(file -> deletionFiles.get(file.fileName()))
                                        .collect(Collectors.toList()))
                        .build();
        assertThat(readVectorValues(builder.newRead().createReader(deletedSplit)))
                .containsExactly(null, 200F);
        assertThat(
                        readVectorValues(
                                builder.newRead()
                                        .createReader(
                                                new IndexedSplit(
                                                        deletedSplit,
                                                        Collections.singletonList(new Range(0, 2)),
                                                        null))))
                .containsExactly((Float) null);
    }

    @Test
    public void testPartialUpdateWithMissingVectorRangeWithoutDeletionVectors() throws Exception {
        // Same partial-vector layout as testPartialUpdateWithMissingVectorRange but without
        // deletion vectors: embedding_v2 is populated only for rows [2, 3], so projecting it must
        // still emit rows [0, 1] as NULL.
        catalog.createTable(identifier(), vectorSchema("json").build(), false);
        write(getTableDefault(), GenericRow.of(0, vector(1)), GenericRow.of(1, vector(1)));
        catalog.alterTable(
                identifier(),
                Collections.singletonList(
                        SchemaChange.addColumn(
                                "embedding_v2", DataTypes.VECTOR(2, DataTypes.FLOAT()))),
                false);
        write(
                getTableDefault(),
                GenericRow.of(2, vector(1), vector(10)),
                GenericRow.of(3, vector(1), vector(10)));
        updateVectors(
                2,
                Collections.singletonList("embedding_v2"),
                GenericRow.of(vector(200)),
                GenericRow.of(vector(200)));
        compactVectorTable();

        ReadBuilder builder = getTableDefault().newReadBuilder().withProjection(new int[] {2});
        List<Split> splits = builder.newScan().plan().splits();
        assertThat(splits).hasSize(1);
        DataSplit split = (DataSplit) splits.get(0);
        assertThat(readVectorValues(builder.newRead().createReader(split)))
                .containsExactly(null, null, 200F, 200F);
    }

    @Test
    public void testNewerVectorUpdateOverPartOfTheColumn() throws Exception {
        // embedding is written for rows [0, 3], then updated for [0, 1] only. Together the two
        // files cover the group, but the newer one overlaps the older, so the sequential reader
        // would keep just [0, 1].
        catalog.createTable(identifier(), vectorSchema("json").build(), false);
        write(
                getTableDefault(),
                GenericRow.of(0, vector(1)),
                GenericRow.of(1, vector(1)),
                GenericRow.of(2, vector(1)),
                GenericRow.of(3, vector(1)));
        updateVectors(
                0,
                Collections.singletonList("embedding"),
                GenericRow.of(vector(100)),
                GenericRow.of(vector(100)));

        ReadBuilder builder = getTableDefault().newReadBuilder().withProjection(new int[] {1});
        assertThat(readVectorValues(builder.newRead().createReader(builder.newScan().plan())))
                .containsExactly(100F, 100F, 1F, 1F);
    }

    @Test
    public void testNewerVectorUpdateOverPartOfTheColumnWithDeletionVectors() throws Exception {
        catalog.createTable(
                identifier(),
                vectorSchema("json")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .build(),
                false);
        write(
                getTableDefault(),
                GenericRow.of(0, vector(10)),
                GenericRow.of(1, vector(11)),
                GenericRow.of(2, vector(12)),
                GenericRow.of(3, vector(13)));
        updateVectors(
                0,
                Collections.singletonList("embedding"),
                GenericRow.of(vector(100)),
                GenericRow.of(vector(101)));

        ReadBuilder builder = getTableDefault().newReadBuilder().withProjection(new int[] {1});
        List<Split> splits = builder.newScan().plan().splits();
        assertThat(splits).hasSize(1);
        DataSplit split = (DataSplit) splits.get(0);

        // Delete one row from the updated range and one from the original range.
        DeletionVector deletionVector = new BitmapDeletionVector();
        deletionVector.delete(1);
        deletionVector.delete(2);
        DeletionVectorsIndexFile indexFile =
                getTableDefault()
                        .store()
                        .newIndexFileHandler()
                        .dvIndex(split.partition(), split.bucket());
        String anchor = retrieveAnchorFile(split.dataFiles(), Function.identity()).fileName();
        Map<String, DeletionFile> deletionFiles =
                indexFile.toDeletionFiles(
                        Collections.singletonList(
                                indexFile.writeSingleFile(
                                        Collections.singletonMap(anchor, deletionVector))));
        DataSplit deletedSplit =
                DataSplit.builder()
                        .withPartition(split.partition())
                        .withBucket(split.bucket())
                        .withBucketPath(split.bucketPath())
                        .withDataFiles(split.dataFiles())
                        .withDataDeletionFiles(
                                split.dataFiles().stream()
                                        .map(file -> deletionFiles.get(file.fileName()))
                                        .collect(Collectors.toList()))
                        .build();
        assertThat(readVectorValues(builder.newRead().createReader(deletedSplit)))
                .containsExactly(100F, 13F);
    }

    @Test
    public void testOlderVectorUpdateNewerThanTheNextKeptFile() throws Exception {
        // [0, 9] s1, then [5, 9] s2, [2, 7] s3 and [0, 4] s4. The newest file and [5, 9] tile the
        // group, but rows [5, 7] must come from [2, 7], which is older than [0, 4] only.
        catalog.createTable(identifier(), vectorSchema("json").build(), false);
        InternalRow[] rows = new InternalRow[10];
        for (int i = 0; i < 10; i++) {
            rows[i] = GenericRow.of(i, vector(1));
        }
        write(getTableDefault(), rows);
        updateVectors(5, Collections.singletonList("embedding"), vectorRows(5, 2));
        updateVectors(2, Collections.singletonList("embedding"), vectorRows(6, 3));
        updateVectors(0, Collections.singletonList("embedding"), vectorRows(5, 4));

        ReadBuilder builder = getTableDefault().newReadBuilder().withProjection(new int[] {1});
        assertThat(readVectorValues(builder.newRead().createReader(builder.newScan().plan()), 10))
                .containsExactly(4F, 4F, 4F, 4F, 4F, 3F, 3F, 3F, 2F, 2F);
    }

    @Test
    public void testVectorColumnBackfilledByTwoUpdatesLeavesTailNull() throws Exception {
        // embedding_v2 is backfilled for [0, 4] and [5, 7] by two updates; [8, 9] stay NULL.
        catalog.createTable(identifier(), vectorSchema("json").build(), false);
        InternalRow[] rows = new InternalRow[10];
        for (int i = 0; i < 10; i++) {
            rows[i] = GenericRow.of(i, vector(1));
        }
        write(getTableDefault(), rows);
        catalog.alterTable(
                identifier(),
                Collections.singletonList(
                        SchemaChange.addColumn(
                                "embedding_v2", DataTypes.VECTOR(2, DataTypes.FLOAT()))),
                false);
        updateVectors(0, Collections.singletonList("embedding_v2"), vectorRows(5, 200));
        updateVectors(5, Collections.singletonList("embedding_v2"), vectorRows(3, 300));

        ReadBuilder builder = getTableDefault().newReadBuilder().withProjection(new int[] {2});
        assertThat(readVectorValues(builder.newRead().createReader(builder.newScan().plan()), 10))
                .containsExactly(200F, 200F, 200F, 200F, 200F, 300F, 300F, 300F, null, null);

        // [0, 4] has no selected row and is pruned by the scan; [8, 9] still needs NULL-filling.
        builder.withRowRanges(Collections.singletonList(new Range(6, 9)));
        assertThat(readVectorValues(builder.newRead().createReader(builder.newScan().plan())))
                .containsExactly(300F, 300F, null, null);

        // Every selected row is backfilled.
        builder.withRowRanges(Arrays.asList(new Range(1, 1), new Range(6, 6)));
        assertThat(readVectorValues(builder.newRead().createReader(builder.newScan().plan())))
                .containsExactly(200F, 300F);
    }

    @Test
    public void testVectorColumnWithAGapUnderRowRanges() throws Exception {
        // embedding_v2 is backfilled for [0, 2] and [6, 9]; rows [3, 5] stay NULL.
        catalog.createTable(identifier(), vectorSchema("json").build(), false);
        InternalRow[] rows = new InternalRow[10];
        for (int i = 0; i < 10; i++) {
            rows[i] = GenericRow.of(i, vector(1));
        }
        write(getTableDefault(), rows);
        catalog.alterTable(
                identifier(),
                Collections.singletonList(
                        SchemaChange.addColumn(
                                "embedding_v2", DataTypes.VECTOR(2, DataTypes.FLOAT()))),
                false);
        updateVectors(0, Collections.singletonList("embedding_v2"), vectorRows(3, 200));
        updateVectors(6, Collections.singletonList("embedding_v2"), vectorRows(4, 300));

        ReadBuilder builder = getTableDefault().newReadBuilder().withProjection(new int[] {0, 2});
        // No selected row is in the gap.
        builder.withRowRanges(Arrays.asList(new Range(1, 1), new Range(7, 7)));
        assertThat(readIdAndVector(builder)).containsExactly("1=200.0", "7=300.0");
        // Row 4 is selected and must be NULL-filled.
        builder.withRowRanges(Arrays.asList(new Range(1, 1), new Range(4, 4), new Range(7, 7)));
        assertThat(readIdAndVector(builder)).containsExactly("1=200.0", "4=null", "7=300.0");
    }

    @ParameterizedTest
    @ValueSource(strings = {"json", "parquet"})
    public void testCompactVectorFilesKeepsLatestColumnValues(String format) throws Exception {
        catalog.createTable(
                identifier(),
                vectorSchema(format)
                        .column("embedding_v2", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .build(),
                false);
        write(
                getTableDefault(),
                GenericRow.of(0, vector(1), vector(10)),
                GenericRow.of(1, vector(1), vector(10)));
        write(
                getTableDefault(),
                GenericRow.of(2, vector(1), vector(10)),
                GenericRow.of(3, vector(1), vector(10)));
        updateVectors(
                2,
                Collections.singletonList("embedding_v2"),
                GenericRow.of(vector(100)),
                GenericRow.of(vector(100)));
        updateVectors(
                2,
                Arrays.asList("embedding", "embedding_v2"),
                GenericRow.of(vector(2), vector(200)),
                GenericRow.of(vector(2), vector(200)));
        updateVectors(
                0,
                Collections.singletonList("embedding_v2"),
                GenericRow.of(vector(300)),
                GenericRow.of(vector(300)));
        List<String> expected = readAllVectors(getTableDefault());
        assertThat(expected)
                .containsExactly("0|1.0|300.0", "1|1.0|300.0", "2|2.0|200.0", "3|2.0|200.0");
        assertThat(vectorFiles(getTableDefault())).hasSize(5);

        compactVectorFiles();

        List<DataFileMeta> vectorFiles = vectorFiles(getTableDefault());
        assertThat(vectorFiles).hasSize(1);
        assertThat(vectorFiles.get(0).nonNullRowIdRange()).isEqualTo(new Range(0, 3));
        assertThat(vectorFiles.get(0).writeCols()).containsExactly("embedding", "embedding_v2");
        assertThat(readAllVectors(getTableDefault())).isEqualTo(expected);
        assertThat(read(getTableDefault(), new int[] {2}))
                .extracting(row -> row.getVector(0).toFloatArray()[0])
                .containsExactly(300F, 300F, 200F, 200F);

        catalog.alterTable(
                identifier(),
                Collections.singletonList(
                        SchemaChange.renameColumn("embedding_v2", "query_embedding")),
                false);
        assertThat(readAllVectors(getTableDefault())).isEqualTo(expected);
    }

    @Test
    public void testCompactVectorFilesSkipsPartiallyPopulatedColumn() throws Exception {
        catalog.createTable(identifier(), vectorSchema("json").build(), false);
        write(getTableDefault(), GenericRow.of(0, vector(1)), GenericRow.of(1, vector(1)));
        catalog.alterTable(
                identifier(),
                Collections.singletonList(
                        SchemaChange.addColumn(
                                "embedding_v2", DataTypes.VECTOR(2, DataTypes.FLOAT()))),
                false);
        write(
                getTableDefault(),
                GenericRow.of(2, vector(1), vector(10)),
                GenericRow.of(3, vector(1), vector(10)));
        updateVectors(
                2,
                Collections.singletonList("embedding_v2"),
                GenericRow.of(vector(200)),
                GenericRow.of(vector(200)));
        List<String> expected = readAllVectors(getTableDefault());
        assertThat(expected)
                .containsExactly("0|1.0|null", "1|1.0|null", "2|1.0|200.0", "3|1.0|200.0");

        compactVectorFiles();

        // embedding_v2 is missing for rows [0, 1], so the merged normal range keeps the vector
        // file of [0, 1] and only the two vector files of [2, 3] are compacted.
        List<DataFileMeta> vectorFiles = vectorFiles(getTableDefault());
        assertThat(vectorFiles)
                .extracting(DataFileMeta::nonNullRowIdRange)
                .containsExactlyInAnyOrder(new Range(0, 1), new Range(2, 3));
        assertThat(readAllVectors(getTableDefault())).isEqualTo(expected);
    }

    @Test
    public void testCompactVectorFilesIgnoresDroppedColumn() throws Exception {
        catalog.createTable(identifier(), vectorSchema("json").build(), false);
        write(getTableDefault(), GenericRow.of(0, vector(1)), GenericRow.of(1, vector(1)));
        write(getTableDefault(), GenericRow.of(2, vector(2)), GenericRow.of(3, vector(2)));
        catalog.alterTable(
                identifier(),
                Collections.singletonList(
                        SchemaChange.addColumn(
                                "embedding_v2", DataTypes.VECTOR(2, DataTypes.FLOAT()))),
                false);
        updateVectors(
                2,
                Collections.singletonList("embedding_v2"),
                GenericRow.of(vector(200)),
                GenericRow.of(vector(200)));
        catalog.alterTable(
                identifier(),
                Collections.singletonList(SchemaChange.dropColumn("embedding_v2")),
                false);
        List<String> expected = readAllVectors(getTableDefault());
        assertThat(expected).containsExactly("0|1.0", "1|1.0", "2|2.0", "3|2.0");

        compactVectorFiles();

        List<DataFileMeta> vectorFiles = vectorFiles(getTableDefault());
        assertThat(vectorFiles).hasSize(1);
        assertThat(vectorFiles.get(0).nonNullRowIdRange()).isEqualTo(new Range(0, 3));
        assertThat(vectorFiles.get(0).writeCols()).containsExactly("embedding");
        assertThat(readAllVectors(getTableDefault())).isEqualTo(expected);
    }

    @Test
    public void testCompactVectorFilesKeepsColumnSequencesWhenIgnoringIndexUpdates()
            throws Exception {
        catalog.createTable(
                identifier(),
                vectorSchema("json")
                        .column("embedding_v2", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .option(CoreOptions.GLOBAL_INDEX_COLUMN_UPDATE_ACTION.key(), "IGNORE")
                        .build(),
                false);
        write(getTableDefault(), GenericRow.of(0, vector(1), vector(10)));
        write(getTableDefault(), GenericRow.of(1, vector(1), vector(10)));
        updateVectors(0, Collections.singletonList("embedding_v2"), GenericRow.of(vector(100)));
        long embeddingSequence =
                vectorFiles(getTableDefault()).stream()
                        .filter(file -> file.writeCols().contains("embedding"))
                        .mapToLong(DataFileMeta::maxSequenceNumber)
                        .max()
                        .getAsLong();
        long updateSequence =
                vectorFiles(getTableDefault()).stream()
                        .mapToLong(DataFileMeta::maxSequenceNumber)
                        .max()
                        .getAsLong();
        assertThat(embeddingSequence).isLessThan(updateSequence);
        List<String> expected = readAllVectors(getTableDefault());

        compactVectorFiles();

        List<DataFileMeta> vectorFiles = vectorFiles(getTableDefault());
        assertThat(vectorFiles).hasSize(1);
        assertThat(vectorFiles.get(0).writeCols()).containsExactly("embedding", "embedding_v2");
        assertThat(vectorFiles.get(0).maxSequenceNumber()).isEqualTo(updateSequence);
        assertThat(vectorFiles.get(0).writeColsSequences())
                .containsExactly(embeddingSequence, updateSequence);
        assertThat(readAllVectors(getTableDefault())).isEqualTo(expected);
    }

    @Test
    public void testCompactVectorFilesRollsByVectorTargetSize() throws Exception {
        catalog.createTable(identifier(), vectorSchema("parquet").build(), false);
        int rowsPerWrite = 1250;
        for (int write = 0; write < 2; write++) {
            InternalRow[] rows = new InternalRow[rowsPerWrite];
            for (int i = 0; i < rowsPerWrite; i++) {
                int id = write * rowsPerWrite + i;
                rows[i] = GenericRow.of(id, vector(id));
            }
            write(getTableDefault(), rows);
        }
        // Non-overlapping files are only rewritten when small; overlap them with an update.
        updateVectors(0, Collections.singletonList("embedding"), vectorRows(rowsPerWrite, 7));
        List<String> expected = readAllVectors(getTableDefault());
        catalog.alterTable(
                identifier(),
                Collections.singletonList(
                        SchemaChange.setOption(CoreOptions.VECTOR_TARGET_FILE_SIZE.key(), "1 b")),
                false);

        compactVectorFiles();

        // The rolling writer checks the target size every 1000 rows.
        List<DataFileMeta> vectorFiles = vectorFiles(getTableDefault());
        vectorFiles.sort(Comparator.comparingLong(DataFileMeta::nonNullFirstRowId));
        assertThat(vectorFiles)
                .extracting(DataFileMeta::nonNullRowIdRange)
                .containsExactly(new Range(0, 999), new Range(1000, 1999), new Range(2000, 2499));
        assertThat(readAllVectors(getTableDefault())).isEqualTo(expected);

        FileStoreTable table = getTableDefault();
        assertThat(
                        new DataEvolutionCompactCoordinator(
                                        table, false, true, table.latestSnapshot().get())
                                .plan())
                .isEmpty();
    }

    private List<String> readAllVectors(FileStoreTable table) throws Exception {
        List<String> result = new ArrayList<>();
        for (InternalRow row : read(table)) {
            StringBuilder builder = new StringBuilder().append(row.getInt(0));
            for (int i = 1; i < row.getFieldCount(); i++) {
                builder.append('|')
                        .append(row.isNullAt(i) ? null : row.getVector(i).toFloatArray()[0]);
            }
            result.add(builder.toString());
        }
        return result;
    }

    private static List<DataFileMeta> vectorFiles(FileStoreTable table) {
        return table.store().newScan().plan().files().stream()
                .map(ManifestEntry::file)
                .filter(file -> file.fileName().contains(".vector."))
                .collect(Collectors.toList());
    }

    private void compactVectorFiles() throws Exception {
        FileStoreTable table = getTableDefault();
        Snapshot snapshot = table.latestSnapshot().get();
        List<CommitMessage> messages = new ArrayList<>();
        for (DataEvolutionCompactTask task :
                new DataEvolutionCompactCoordinator(table, false, true, snapshot).plan()) {
            messages.add(task.doCompact(table, commitUser));
        }
        messages.addAll(
                new DataEvolutionCompactionCommitPreparation(table, snapshot).prepare(messages));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(messages);
        }
    }

    private static List<String> readIdAndVector(ReadBuilder builder) throws IOException {
        List<String> actual = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().createReader(builder.newScan().plan())) {
            reader.forEachRemaining(
                    row ->
                            actual.add(
                                    row.getInt(0)
                                            + "="
                                            + (row.isNullAt(1)
                                                    ? null
                                                    : row.getVector(1).toFloatArray()[0])));
        }
        return actual;
    }

    private static InternalRow[] vectorRows(int count, float value) {
        InternalRow[] rows = new InternalRow[count];
        for (int i = 0; i < count; i++) {
            rows[i] = GenericRow.of(vector(value));
        }
        return rows;
    }

    private List<Float> readVectorValues(RecordReader<InternalRow> reader) throws IOException {
        return readVectorValues(reader, 4);
    }

    private List<Float> readVectorValues(RecordReader<InternalRow> reader, int maxRows)
            throws IOException {
        List<Float> actual = new ArrayList<>();
        try (RecordReader<InternalRow> closeable = reader) {
            closeable.forEachRemaining(
                    row -> {
                        // Fail promptly if an all-missing projection produces unbounded NULL rows.
                        assertThat(actual.size()).isLessThan(maxRows);
                        actual.add(row.isNullAt(0) ? null : row.getVector(0).toFloatArray()[0]);
                    });
        }
        return actual;
    }

    private Schema.Builder vectorSchema(String format) {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("embedding", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option(CoreOptions.VECTOR_FILE_FORMAT.key(), format)
                .option(CoreOptions.FILE_COMPRESSION.key(), "none")
                .option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2");
    }

    private static BinaryVector vector(float value) {
        return BinaryVector.fromPrimitiveArray(new float[] {value, 0});
    }

    @Test
    public void testIncrementalReadOfABlobColumnNextToAVectorColumn() throws Exception {
        // A delta that writes b for rows [2, 3] and u for [0, 3] has no normal file. The blob
        // reader must cover the whole group, or the vector values land on the wrong row ids.
        createTableWithBlobAndVector();
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("u"), vectors(10, 4));
        updateVectors(2, Collections.singletonList("b"), blobs("b2", "b3"));

        ReadBuilder readBuilder = incrementalBlobAndVectorRead(table, base, base + 2);
        assertBlobAndVectorRows(
                readBuilder.newRead().createReader(readBuilder.newScan().plan()),
                "null@10.0@0",
                "null@11.0@1",
                "b2@12.0@2",
                "b3@13.0@3");

        ReadBuilder ranged = readBuilder.withRowRanges(Collections.singletonList(new Range(0, 3)));
        assertBlobAndVectorRows(
                ranged.newRead().createReader(ranged.newScan().plan()),
                "null@10.0@0",
                "null@11.0@1",
                "b2@12.0@2",
                "b3@13.0@3");

        for (List<String> columns :
                Arrays.asList(Arrays.asList("b", "u"), Collections.singletonList("u"))) {
            List<DataField> fields = new ArrayList<>(table.rowType().project(columns).getFields());
            fields.add(SpecialFields.SEQUENCE_NUMBER);
            ReadBuilder withSequence =
                    incrementalRead(table, base, base + 2).withReadType(new RowType(fields));
            assertThat(readProjected(withSequence, row -> row.getLong(columns.size())))
                    .containsExactly(base + 1, base + 1, base + 2, base + 2);
        }
    }

    @Test
    public void testIncrementalReadOfABlobColumnWithAPartialVectorColumn() throws Exception {
        // u is rewritten for rows [1, 2] after covering [0, 3], so the vector read is planned by
        // range. The blob file covers only [2, 3] and must still span the group's rows.
        createTableWithBlobAndVector();
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("u"), vectors(10, 4));
        updateVectors(1, Collections.singletonList("u"), vectors(100, 2));
        updateVectors(2, Collections.singletonList("b"), blobs("b2", "b3"));

        ReadBuilder readBuilder = incrementalBlobAndVectorRead(table, base, base + 3);
        assertBlobAndVectorRows(
                readBuilder.newRead().createReader(readBuilder.newScan().plan()),
                "null@10.0@0",
                "null@100.0@1",
                "b2@101.0@2",
                "b3@13.0@3");

        ReadBuilder ranged = readBuilder.withRowRanges(Collections.singletonList(new Range(1, 2)));
        assertBlobAndVectorRows(
                ranged.newRead().createReader(ranged.newScan().plan()),
                "null@100.0@1",
                "b2@101.0@2");
    }

    @Test
    public void testIncrementalSequenceUsesResolvedBlobVersion() throws Exception {
        createTableWithBlobAndVector();
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("b"), blobs("old0", "old1", "old2", "old3"));
        updateVectors(3, Collections.singletonList("u"), vectors(13, 1));
        updateVectors(
                0,
                Collections.singletonList("b"),
                blobs("new0")[0],
                GenericRow.of(BlobPlaceholder.INSTANCE),
                GenericRow.of((Object) null),
                GenericRow.of(BlobPlaceholder.INSTANCE));

        ReadBuilder read = incrementalRead(table, base, base + 3);
        DataField blob = table.rowType().getField("b");
        assertThat(
                        readProjected(
                                read.withReadType(RowType.of(blob, SpecialFields.SEQUENCE_NUMBER)),
                                row ->
                                        (row.isNullAt(0)
                                                        ? "null"
                                                        : new String(
                                                                row.getBlob(0).toData(),
                                                                StandardCharsets.UTF_8))
                                                + "@"
                                                + row.getLong(1)))
                .containsExactly(
                        "new0@" + (base + 3),
                        "old1@" + (base + 1),
                        "null@" + (base + 3),
                        "old3@" + (base + 2));
        assertThat(
                        readProjected(
                                read.withReadType(RowType.of(SpecialFields.SEQUENCE_NUMBER)),
                                row -> row.getLong(0)))
                .containsExactly(base + 3, base + 1, base + 3, base + 2);

        ReadBuilder single = incrementalRead(table, base + 2, base + 3);
        assertThat(
                        readProjected(
                                single.withReadType(
                                        RowType.of(blob, SpecialFields.SEQUENCE_NUMBER)),
                                row ->
                                        (row.isNullAt(0)
                                                        ? "null"
                                                        : new String(
                                                                row.getBlob(0).toData(),
                                                                StandardCharsets.UTF_8))
                                                + "@"
                                                + row.getLong(1)))
                .containsExactly("new0@" + (base + 3), "null@-1", "null@" + (base + 3), "null@-1");
        assertThat(
                        readProjected(
                                single.withReadType(RowType.of(SpecialFields.SEQUENCE_NUMBER)),
                                row -> row.getLong(0)))
                .containsExactly(base + 3, -1L, base + 3, -1L);
        assertFileMetadata(single.withReadType(RowType.of(blob, SpecialFields.SEQUENCE_NUMBER)));
    }

    @Test
    public void testIncrementalSequenceOpensBlobOnceAcrossVectorUpdates() throws Exception {
        createTableWithBlobAndVector();
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn("v", DataTypes.VECTOR(2, DataTypes.FLOAT())),
                false);
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(
                0,
                Arrays.asList("u", "v"),
                GenericRow.of(vector(10), vector(20)),
                GenericRow.of(vector(11), vector(21)),
                GenericRow.of(vector(12), vector(22)),
                GenericRow.of(vector(13), vector(23)));
        updateVectors(1, Collections.singletonList("u"), vectors(101, 1));
        updateVectors(3, Collections.singletonList("u"), vectors(103, 1));
        updateVectors(
                0,
                Collections.singletonList("b"),
                blobs("b0")[0],
                GenericRow.of(BlobPlaceholder.INSTANCE),
                blobs("b2")[0],
                blobs("b3")[0]);

        AtomicInteger blobOpens = new AtomicInteger();
        LocalFileIO fileIO =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        if (isBlobFile(path.getName())) {
                            blobOpens.incrementAndGet();
                        }
                        return super.newInputStream(path);
                    }
                };
        FileStoreTable countingTable =
                FileStoreTableFactory.create(fileIO, table.location(), table.schema());
        ReadBuilder read =
                incrementalRead(countingTable, base, base + 4)
                        .withReadType(
                                RowType.of(
                                        table.rowType().getField("b"),
                                        SpecialFields.SEQUENCE_NUMBER));
        assertThat(readProjected(read, row -> row.getLong(1)))
                .containsExactly(base + 4, base + 2, base + 4, base + 4);
        assertThat(blobOpens.get()).isEqualTo(1);

        blobOpens.set(0);
        read.withReadType(RowType.of(table.rowType().getField("u"), SpecialFields.SEQUENCE_NUMBER));
        assertThat(
                        readProjected(
                                read,
                                row -> {
                                    return row.getVector(0).toFloatArray()[0]
                                            + "@"
                                            + row.getLong(1);
                                }))
                .containsExactly(
                        "10.0@" + (base + 4),
                        "101.0@" + (base + 2),
                        "12.0@" + (base + 4),
                        "103.0@" + (base + 4));
        assertThat(blobOpens.get()).isEqualTo(1);

        List<Split> splits = read.newScan().plan().splits();
        assertThat(splits).hasSize(1);
        IndexedSplit selected =
                new IndexedSplit(
                        (DataSplit) splits.get(0),
                        Arrays.asList(new Range(1, 1), new Range(3, 3)),
                        null);
        List<Long> selectedSequences = new ArrayList<>();
        read.newRead()
                .createReader(selected)
                .forEachRemaining(row -> selectedSequences.add(row.getLong(1)));
        assertThat(selectedSequences).containsExactly(base + 2, base + 4);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testIncrementalSequenceKeepsRowsWhenIgnoringAnUnreadableBlob(boolean corrupt)
            throws Exception {
        createTableWithBlobAndVector();
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("b"), blobs("old0", "old1", "old2", "old3"));
        updateVectors(0, Collections.singletonList("u"), vectors(10, 2));
        updateVectors(1, Collections.singletonList("b"), blobs("new1", "new2"));

        RowType readType = RowType.of(table.rowType().getField("u"), SpecialFields.SEQUENCE_NUMBER);
        ReadBuilder builder = incrementalRead(table, base, base + 3).withReadType(readType);
        List<Split> splits = builder.newScan().plan().splits();
        assertThat(splits).hasSize(1);
        String ignoredBlob =
                ((DataSplit) splits.get(0))
                        .dataFiles().stream()
                                .filter(
                                        file ->
                                                isBlobFile(file.fileName())
                                                        && file.maxSequenceNumber() == base + 3)
                                .findFirst()
                                .get()
                                .fileName();

        Map<String, Integer> opens = new HashMap<>();
        FileStoreTable tableWithFailure = withUnreadableFile(table, ignoredBlob, corrupt, opens);
        ReadBuilder read = incrementalRead(tableWithFailure, base, base + 3).withReadType(readType);
        assertThat(
                        readProjected(
                                read,
                                row ->
                                        (row.isNullAt(0)
                                                        ? "null"
                                                        : row.getVector(0).toFloatArray()[0])
                                                + "@"
                                                + row.getLong(1)))
                .containsExactly(
                        "10.0@" + (base + 2),
                        "11.0@" + (base + 2),
                        "null@" + (base + 1),
                        "null@" + (base + 1));
        assertThat(opens.get(ignoredBlob)).isEqualTo(1);

        // Projecting the BLOB column itself drops rows 1 and 2, whose newest version is in the
        // ignored file, instead of reading the overwritten old1 and old2.
        RowType blobReadType =
                RowType.of(
                        table.rowType().getField("b"),
                        SpecialFields.ROW_ID,
                        SpecialFields.SEQUENCE_NUMBER);
        ReadBuilder blobRead =
                incrementalRead(tableWithFailure, base, base + 3).withReadType(blobReadType);
        assertThat(
                        readProjected(
                                blobRead,
                                row ->
                                        (row.isNullAt(0)
                                                        ? "null"
                                                        : new String(
                                                                row.getBlob(0).toData(),
                                                                StandardCharsets.UTF_8))
                                                + "@"
                                                + row.getLong(1)
                                                + "@"
                                                + row.getLong(2)))
                .containsExactly("old0@0@" + (base + 2), "old3@3@" + (base + 1));

        // Projecting BLOB without _ROW_ID drops the same rows.
        ReadBuilder blobOnlyRead =
                incrementalRead(tableWithFailure, base, base + 3)
                        .withReadType(RowType.of(table.rowType().getField("b")));
        assertThat(
                        readProjected(
                                blobOnlyRead,
                                row -> new String(row.getBlob(0).toData(), StandardCharsets.UTF_8)))
                .containsExactly("old0", "old3");

        // Ignoring the older full-range BLOB file drops rows 0 and 3, which only had a version
        // there, while the newer partial file survives.
        String olderBlob =
                ((DataSplit) splits.get(0))
                        .dataFiles().stream()
                                .filter(
                                        file ->
                                                isBlobFile(file.fileName())
                                                        && file.maxSequenceNumber() == base + 1)
                                .findFirst()
                                .get()
                                .fileName();
        Map<String, Integer> olderOpens = new HashMap<>();
        FileStoreTable tableWithMissingOldBlob =
                withUnreadableFile(table, olderBlob, corrupt, olderOpens);
        ReadBuilder olderMissingRead =
                incrementalRead(tableWithMissingOldBlob, base, base + 3).withReadType(blobReadType);
        assertThat(
                        readProjected(
                                olderMissingRead,
                                row ->
                                        (row.isNullAt(0)
                                                        ? "null"
                                                        : new String(
                                                                row.getBlob(0).toData(),
                                                                StandardCharsets.UTF_8))
                                                + "@"
                                                + row.getLong(1)
                                                + "@"
                                                + row.getLong(2)))
                .containsExactly("new1@1@" + (base + 3), "new2@2@" + (base + 3));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testIgnoredRequiredBlobVersionDropsRows(boolean corrupt) throws Exception {
        createTableWithBlobAndVector(false, true);
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("b"), blobs("old0", "old1", "old2", "old3"));
        updateVectors(1, Collections.singletonList("b"), blobs("new1", "new2"));

        RowType readType = RowType.of(table.rowType().getField("b"), SpecialFields.ROW_ID);
        List<Split> splits =
                incrementalRead(table, base, base + 2)
                        .withReadType(readType)
                        .newScan()
                        .plan()
                        .splits();
        assertThat(splits).hasSize(1);
        String olderBlob =
                ((DataSplit) splits.get(0))
                        .dataFiles().stream()
                                .filter(file -> file.maxSequenceNumber() == base + 1)
                                .findFirst()
                                .get()
                                .fileName();

        // The missing NOT NULL values belong to the ignored file, so the rows are dropped.
        FileStoreTable tableWithFailure =
                withUnreadableFile(table, olderBlob, corrupt, new HashMap<>());
        ReadBuilder read = incrementalRead(tableWithFailure, base, base + 2).withReadType(readType);
        assertThat(
                        readProjected(
                                read,
                                row ->
                                        new String(row.getBlob(0).toData(), StandardCharsets.UTF_8)
                                                + "@"
                                                + row.getLong(1)))
                .containsExactly("new1@1", "new2@2");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testIgnoredProjectedVectorDoesNotShiftHiddenBlobSequence(boolean corrupt)
            throws Exception {
        createTableWithBlobAndVector();
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("b"), blobs("old0", "old1", "old2", "old3"));
        updateVectors(0, Collections.singletonList("u"), vectors(10, 4));
        updateVectors(1, Collections.singletonList("u"), vectors(101, 1));
        updateVectors(1, Collections.singletonList("b"), blobs("new1"));

        RowType readType =
                RowType.of(
                        table.rowType().getField("u"),
                        SpecialFields.ROW_ID,
                        SpecialFields.SEQUENCE_NUMBER);
        List<Split> splits =
                incrementalRead(table, base, base + 4)
                        .withReadType(readType)
                        .newScan()
                        .plan()
                        .splits();
        assertThat(splits).hasSize(1);
        String ignoredVector =
                ((DataSplit) splits.get(0))
                        .dataFiles().stream()
                                .filter(
                                        file ->
                                                !isBlobFile(file.fileName())
                                                        && file.maxSequenceNumber() == base + 3)
                                .findFirst()
                                .get()
                                .fileName();
        Map<String, Integer> opens = new HashMap<>();
        FileStoreTable tableWithFailure = withUnreadableFile(table, ignoredVector, corrupt, opens);
        ReadBuilder read = incrementalRead(tableWithFailure, base, base + 4).withReadType(readType);
        assertThat(readProjected(read, row -> row.getLong(1) + "@" + row.getLong(2)))
                .containsExactly("0@" + (base + 2), "2@" + (base + 2), "3@" + (base + 2));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testIgnoredRolledVectorKeepsProjectedBlobRowsAligned(boolean corrupt)
            throws Exception {
        createTableWithBlobAndVector(false, true);
        updateVectors(0, Collections.singletonList("b"), blobs("old0", "old1", "old2", "old3"));
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn("v", DataTypes.VECTOR(2, DataTypes.FLOAT())),
                false);
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(
                0,
                Collections.singletonList("b"),
                blobs("b0")[0],
                GenericRow.of(BlobPlaceholder.INSTANCE),
                blobs("b2")[0],
                blobs("b3")[0]);
        updateVectors(0, Collections.singletonList("u"), vectors(10, 1));
        updateVectors(1, Collections.singletonList("u"), vectors(11, 1));
        updateVectors(2, Collections.singletonList("u"), vectors(12, 2));
        updateVectors(1, Collections.singletonList("v"), vectors(21, 1));

        RowType readType =
                RowType.of(
                        table.rowType().getField("b"),
                        table.rowType().getField("u"),
                        SpecialFields.ROW_ID,
                        SpecialFields.SEQUENCE_NUMBER);
        List<Split> splits =
                incrementalRead(table, base, base + 5)
                        .withReadType(readType)
                        .newScan()
                        .plan()
                        .splits();
        assertThat(splits).hasSize(1);
        String ignoredVector =
                ((DataSplit) splits.get(0))
                        .dataFiles().stream()
                                .filter(file -> file.maxSequenceNumber() == base + 3)
                                .findFirst()
                                .get()
                                .fileName();
        Map<String, Integer> opens = new HashMap<>();
        FileStoreTable tableWithFailure = withUnreadableFile(table, ignoredVector, corrupt, opens);
        ReadBuilder read = incrementalRead(tableWithFailure, base, base + 5).withReadType(readType);
        assertThat(
                        readProjected(
                                read,
                                row ->
                                        new String(row.getBlob(0).toData(), StandardCharsets.UTF_8)
                                                + "@"
                                                + row.getVector(1).toFloatArray()[0]
                                                + "@"
                                                + row.getLong(2)
                                                + "@"
                                                + row.getLong(3)))
                .containsExactly(
                        "b0@10.0@0@" + (base + 2),
                        "b2@12.0@2@" + (base + 4),
                        "b3@13.0@3@" + (base + 4));
        assertThat(opens.get(ignoredVector)).isEqualTo(1);
        assertThat(
                        opens.entrySet().stream()
                                .filter(entry -> isBlobFile(entry.getKey()))
                                .mapToInt(Map.Entry::getValue)
                                .sum())
                .isEqualTo(1);
        ReadBuilder narrow =
                tableWithFailure
                        .newReadBuilder()
                        .withReadType(RowType.of(table.rowType().getField("u")));
        List<Float> vectors = new ArrayList<>();
        narrow.newRead()
                .createReader(splits.get(0))
                .forEachRemaining(row -> vectors.add(row.getVector(0).toFloatArray()[0]));
        assertThat(vectors).containsExactly(10F, 12F, 13F);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testLimitKeepsLaterSplitsWhenIgnoringLostVectorFile(boolean corrupt)
            throws Exception {
        FileStoreTable table = createTwoGroupLimitTable();
        long base = table.latestSnapshot().get().id() - 3;

        RowType readType =
                RowType.of(
                        table.rowType().getField("u"),
                        table.rowType().getField("v"),
                        SpecialFields.ROW_ID);
        ReadBuilder complete =
                incrementalRead(table, base, base + 3).withReadType(readType).withLimit(4);
        List<Split> completeSplits = complete.newScan().plan().splits();
        assertThat(completeSplits).hasSize(1);
        assertThat(readProjected(complete, row -> row.getLong(2))).containsExactly(0L, 1L, 2L, 3L);

        String lostVector =
                ((DataSplit) completeSplits.get(0))
                        .dataFiles().stream()
                                .filter(file -> file.maxSequenceNumber() == base + 1)
                                .findFirst()
                                .get()
                                .fileName();
        FileStoreTable tableWithLost =
                withUnreadableFile(table, lostVector, corrupt, new HashMap<>());
        ReadBuilder read =
                incrementalRead(tableWithLost, base, base + 3).withReadType(readType).withLimit(4);
        assertThat(read.newScan().plan().splits()).hasSize(2);
        assertThat(readProjected(read, row -> row.getLong(2))).containsExactly(3L, 4L, 5L, 6L);
    }

    @Test
    public void testLimitKeepsLaterSplitsWhenSkippingJsonParseErrors() throws Exception {
        FileStoreTable table = createTwoGroupLimitTable();
        long base = table.latestSnapshot().get().id() - 3;
        RowType readType =
                RowType.of(
                        table.rowType().getField("u"),
                        table.rowType().getField("v"),
                        SpecialFields.ROW_ID);
        List<Split> splits =
                incrementalRead(table, base, base + 3)
                        .withReadType(readType)
                        .withLimit(4)
                        .newScan()
                        .plan()
                        .splits();
        assertThat(splits).hasSize(1);
        DataFileMeta uFile =
                ((DataSplit) splits.get(0))
                        .dataFiles().stream()
                                .filter(file -> file.maxSequenceNumber() == base + 1)
                                .findFirst()
                                .get();
        replaceJsonLine(table, uFile, 1, "{not-valid-json");

        // No ignore option is set: only the vector format can skip the bad line of row 1.
        FileStoreTable ignoreParseTable =
                table.copy(Collections.singletonMap("json.ignore-parse-errors", "true"));
        ReadBuilder read =
                incrementalRead(ignoreParseTable, base, base + 3)
                        .withReadType(readType)
                        .withLimit(4);
        assertThat(read.newScan().plan().splits()).hasSize(2);
        assertThat(readProjected(read, row -> row.getLong(2)))
                .containsExactly(0L, 2L, 3L, 4L, 5L, 6L);
    }

    private FileStoreTable createTwoGroupLimitTable() throws Exception {
        createTableWithBlobAndVector();
        FileStoreTable writeTable = getTableDefault();
        try (BatchTableWrite write =
                        writeTable
                                .newBatchWriteBuilder()
                                .newWrite()
                                .withWriteType(
                                        writeTable
                                                .rowType()
                                                .project(Collections.singletonList("id")));
                BatchTableCommit commit = writeTable.newBatchWriteBuilder().newCommit()) {
            for (int i = 4; i < 7; i++) {
                write.write(GenericRow.of(i));
            }
            commit.commit(write.prepareCommit());
        }
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn("v", DataTypes.VECTOR(2, DataTypes.FLOAT())),
                false);
        FileStoreTable table =
                getTableDefault()
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 b"));
        updateVectors(0, Collections.singletonList("u"), vectors(10, 3));
        updateVectors(1, Collections.singletonList("v"), vectors(21, 3));
        updateVectors(4, Collections.singletonList("v"), vectors(24, 3));
        return table;
    }

    @Test
    public void testUnprojectedVectorFileFormatIsNotDiscovered() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("u", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(
                                CoreOptions.VECTOR_FILE_FORMAT.key(),
                                UnloadableFormatFactory.IDENTIFIER)
                        .option(CoreOptions.FILE_COMPRESSION.key(), "none")
                        .build(),
                false);
        FileStoreTable writeTable = getTableDefault();
        try (BatchTableWrite write =
                        writeTable
                                .newBatchWriteBuilder()
                                .newWrite()
                                .withWriteType(
                                        writeTable
                                                .rowType()
                                                .project(Collections.singletonList("id")));
                BatchTableCommit commit = writeTable.newBatchWriteBuilder().newCommit()) {
            for (int i = 0; i < 4; i++) {
                write.write(GenericRow.of(i));
            }
            commit.commit(write.prepareCommit());
        }
        updateVectors(0, Collections.singletonList("u"), vectors(10, 4));

        FileStoreTable table = getTableDefault();
        // The normal file supplies every row ID, so the vector file is not read.
        RowType readType = RowType.of(SpecialFields.ROW_ID);
        UnloadableFormatFactory.setLoadable(false);
        try {
            assertThat(
                            readProjected(
                                    table.newReadBuilder().withReadType(readType),
                                    row -> row.getLong(0)))
                    .containsExactly(0L, 1L, 2L, 3L);
            assertThat(
                            readProjected(
                                    table.newReadBuilder().withReadType(readType).withLimit(2),
                                    row -> row.getLong(0)))
                    .startsWith(0L, 1L);
        } finally {
            UnloadableFormatFactory.setLoadable(true);
        }
    }

    private static FileStoreTable withUnreadableFile(
            FileStoreTable table, String fileName, boolean corrupt, Map<String, Integer> opens) {
        LocalFileIO fileIO =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        opens.merge(path.getName(), 1, Integer::sum);
                        if (path.getName().equals(fileName)) {
                            throw new IOException("Cannot open " + fileName);
                        }
                        return super.newInputStream(path);
                    }

                    @Override
                    public boolean exists(Path path) throws IOException {
                        return (corrupt || !path.getName().equals(fileName)) && super.exists(path);
                    }
                };
        return FileStoreTableFactory.create(fileIO, table.location(), table.schema())
                .copy(
                        Collections.singletonMap(
                                (corrupt
                                                ? CoreOptions.SCAN_IGNORE_CORRUPT_FILE
                                                : CoreOptions.SCAN_IGNORE_LOST_FILE)
                                        .key(),
                                "true"));
    }

    @Test
    public void testVectorSequenceGapDoesNotReadUnprojectedVector() throws Exception {
        createTableWithBlobAndVector();
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn("v", DataTypes.VECTOR(2, DataTypes.FLOAT())),
                false);
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("v"), vectors(20, 4));
        updateVectors(2, Collections.singletonList("u"), vectors(12, 2));

        RowType readType = RowType.of(table.rowType().getField("u"), SpecialFields.SEQUENCE_NUMBER);
        List<Split> splits =
                incrementalRead(table, base, base + 2)
                        .withReadType(readType)
                        .newScan()
                        .plan()
                        .splits();
        assertThat(splits).hasSize(1);
        String hiddenVector =
                ((DataSplit) splits.get(0))
                        .dataFiles().stream()
                                .filter(file -> file.maxSequenceNumber() == base + 1)
                                .findFirst()
                                .get()
                                .fileName();
        Map<String, Integer> opens = new HashMap<>();
        FileStoreTable tableWithFailure = withUnreadableFile(table, hiddenVector, false, opens);
        ReadBuilder read = incrementalRead(tableWithFailure, base, base + 2).withReadType(readType);
        assertThat(
                        readProjected(
                                read,
                                row ->
                                        (row.isNullAt(0)
                                                        ? "null"
                                                        : row.getVector(0).toFloatArray()[0])
                                                + "@"
                                                + row.getLong(1)))
                .containsExactly(
                        "null@" + (base + 1),
                        "null@" + (base + 1),
                        "12.0@" + (base + 2),
                        "13.0@" + (base + 2));
        assertThat(opens).doesNotContainKey(hiddenVector);

        ReadBuilder rowId =
                tableWithFailure
                        .newReadBuilder()
                        .withReadType(
                                RowType.of(table.rowType().getField("u"), SpecialFields.ROW_ID));
        assertVectorRows(
                rowId.newRead().createReader(splits.get(0)),
                "null@0",
                "null@1",
                "12.0@2",
                "13.0@3");
        assertThat(opens).doesNotContainKey(hiddenVector);
    }

    @Test
    public void testIncrementalReadChecksRequiredBlobCoverage() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("a", DataTypes.BLOB())
                        .column("b", DataTypes.BLOB().notNull())
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < 4; i++) {
                write.write(GenericRow.of(i, null, new BlobData(new byte[] {1})));
            }
            commit.commit(write.prepareCommit());
        }
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("a"), blobs("a0", "a1", "a2", "a3"));
        updateVectors(2, Collections.singletonList("b"), blobs("b2", "b3"));

        RowType blobWithRowId = RowType.of(table.rowType().getField("b"), SpecialFields.ROW_ID);
        ReadBuilder merged = incrementalRead(table, base, base + 2).withReadType(blobWithRowId);
        List<Split> splits = merged.newScan().plan().splits();
        assertThat(splits).hasSize(1);
        DataSplit split = (DataSplit) splits.get(0);
        assertThatThrownBy(() -> readProjected(merged, row -> row.getLong(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is not null but can't find any file contains it");
        IndexedSplit suffix =
                new IndexedSplit(split, Collections.singletonList(new Range(2, 3)), null);
        List<String> selectedBlobs = new ArrayList<>();
        merged.newRead()
                .createReader(suffix)
                .forEachRemaining(
                        row ->
                                selectedBlobs.add(
                                        new String(row.getBlob(0).toData(), StandardCharsets.UTF_8)
                                                + "@"
                                                + row.getLong(1)));
        assertThat(selectedBlobs).containsExactly("b2@2", "b3@3");

        ReadBuilder single =
                incrementalRead(table, base, base + 1)
                        .withReadType(
                                RowType.of(
                                        table.rowType().getField("a"),
                                        table.rowType().getField("b")));
        assertThatThrownBy(() -> readProjected(single, row -> row.isNullAt(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is not null but can't find any file contains it");
        DataSplit singleSplit = (DataSplit) single.newScan().plan().splits().get(0);
        IndexedSplit disjoint =
                new IndexedSplit(singleSplit, Collections.singletonList(new Range(4, 4)), null);
        single.newRead()
                .createReader(disjoint)
                .forEachRemaining(
                        row -> {
                            throw new AssertionError("The selection is outside the split");
                        });

        for (int version = 3; version <= 4; version++) {
            updateVectors(
                    0,
                    Collections.singletonList("b"),
                    GenericRow.of(BlobPlaceholder.INSTANCE),
                    blobs("b1")[0]);
            ReadBuilder unresolved =
                    incrementalRead(table, base + 2, base + version).withReadType(blobWithRowId);
            assertThatThrownBy(() -> readProjected(unresolved, row -> row.getLong(1)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("is not null but can't find any file contains it");
        }
    }

    @Test
    public void testIncrementalVectorOnlyReadKeepsRowsWithoutAVectorProvider() throws Exception {
        // b covers [0, 3] and u only [2, 3]. Projecting u keeps b in the scan to span rows 0 and
        // 1, but the reader must return those rows with a NULL vector without opening b.
        createTableWithBlobAndVector();
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("b"), blobs("b0", "b1", "b2", "b3"));
        updateVectors(2, Collections.singletonList("u"), vectors(12, 2));

        ReadBuilder readBuilder =
                table.copy(
                                Collections.singletonMap(
                                        CoreOptions.INCREMENTAL_BETWEEN.key(),
                                        base + "," + (base + 2)))
                        .newReadBuilder()
                        .withReadType(
                                RowType.of(table.rowType().getField("u"), SpecialFields.ROW_ID));
        assertVectorRows(
                readBuilder.newRead().createReader(readBuilder.newScan().plan()),
                "null@0",
                "null@1",
                "12.0@2",
                "13.0@3");

        ReadBuilder ranged = readBuilder.withRowRanges(Collections.singletonList(new Range(1, 2)));
        assertVectorRows(
                ranged.newRead().createReader(ranged.newScan().plan()), "null@1", "12.0@2");

        ReadBuilder withSequence =
                incrementalRead(table, base, base + 2)
                        .withReadType(
                                RowType.of(
                                        table.rowType().getField("u"),
                                        SpecialFields.SEQUENCE_NUMBER));
        assertThat(readProjected(withSequence, row -> row.getLong(1)))
                .containsExactly(base + 1, base + 1, base + 2, base + 2);
    }

    @Test
    public void testVectorDeltaRetainsFileMetadataWithoutVectorProjection() throws Exception {
        createTableWithBlobAndVector();
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("u"), vectors(10, 4));

        ReadBuilder singleFile = incrementalRead(table, base, base + 1);
        assertFileMetadata(singleFile.withReadType(RowType.of(SpecialFields.ROW_ID)));
        assertFileMetadata(singleFile.withProjection(new int[0]));

        updateVectors(0, Collections.singletonList("u"), vectors(20, 4));
        ReadBuilder twoUpdates = incrementalRead(table, base, base + 2);
        DataSplit twoUpdatesSplit = (DataSplit) twoUpdates.newScan().plan().splits().get(0);
        String secondFullFile =
                twoUpdatesSplit.dataFiles().stream()
                        .filter(file -> file.maxSequenceNumber() == base + 2)
                        .findFirst()
                        .get()
                        .fileName();
        assertFileMetadata(twoUpdates.withProjection(new int[0]));
        assertFilePositions(
                twoUpdates.withProjection(new int[] {0}),
                twoUpdatesSplit,
                secondFullFile,
                0L,
                1L,
                2L,
                3L);

        // Newer vector file covers only [0, 1] while the older file covers [0, 3]. Selecting [0, 1]
        // still preserves physical file positions from the covering newer file, and selecting
        // [2, 3] on the unpruned split preserves positions from the older covering file.
        updateVectors(0, Collections.singletonList("u"), vectors(30, 2));
        ReadBuilder partialUpdate = incrementalRead(table, base, base + 3);
        DataSplit unprunedSplit = (DataSplit) partialUpdate.newScan().plan().splits().get(0);
        assertThat(unprunedSplit.dataFiles()).hasSize(3);
        String partialNewerFile =
                unprunedSplit.dataFiles().stream()
                        .filter(file -> file.maxSequenceNumber() == base + 3)
                        .findFirst()
                        .get()
                        .fileName();
        IndexedSplit prefixSplit =
                new IndexedSplit(unprunedSplit, Collections.singletonList(new Range(0, 1)), null);
        assertFilePositions(
                partialUpdate.withProjection(new int[0]), prefixSplit, partialNewerFile, 0L, 1L);
        assertFilePositions(
                partialUpdate.withProjection(new int[] {0}), prefixSplit, partialNewerFile, 0L, 1L);
        IndexedSplit suffixSplit =
                new IndexedSplit(unprunedSplit, Collections.singletonList(new Range(2, 3)), null);
        assertFilePositions(
                partialUpdate.withProjection(new int[0]), suffixSplit, secondFullFile, 2L, 3L);
        assertFilePositions(
                partialUpdate.withProjection(new int[] {0}), suffixSplit, secondFullFile, 2L, 3L);

        // When file skipping is enabled on a multi-file group, do not drop rows by delegating
        // exclusively to an unreadable unprojected vector file.
        Map<String, Integer> opens = new HashMap<>();
        FileStoreTable tableWithLostVector =
                withUnreadableFile(table, secondFullFile, false, opens);
        ReadBuilder lostTwoUpdates = incrementalRead(tableWithLostVector, base, base + 2);
        assertThat(readProjected(lostTwoUpdates.withProjection(new int[0]), row -> true))
                .hasSize(4);
        assertThat(
                        readProjected(
                                lostTwoUpdates.withReadType(
                                        RowType.of(
                                                table.rowType().getField("id"),
                                                SpecialFields.ROW_ID)),
                                row -> row.getLong(1)))
                .containsExactly(0L, 1L, 2L, 3L);
        assertThat(opens).doesNotContainKey(secondFullFile);
    }

    private static void assertFilePositions(
            ReadBuilder builder, Split split, String expectedFileName, Long... expectedPositions)
            throws IOException {
        List<Long> positions = new ArrayList<>();
        try (RecordReader<InternalRow> reader = builder.newRead().createReader(split)) {
            RecordReader.RecordIterator<InternalRow> batch;
            while ((batch = reader.readBatch()) != null) {
                try {
                    assertThat(batch).isInstanceOf(FileRecordIterator.class);
                    FileRecordIterator<InternalRow> fileBatch =
                            (FileRecordIterator<InternalRow>) batch;
                    assertThat(fileBatch.filePath().getName()).isEqualTo(expectedFileName);
                    while (fileBatch.next() != null) {
                        positions.add(fileBatch.returnedPosition());
                    }
                } finally {
                    batch.releaseBatch();
                }
            }
        }
        assertThat(positions).containsExactly(expectedPositions);
    }

    private static void assertFileMetadata(ReadBuilder builder) throws IOException {
        List<Split> splits = builder.newScan().plan().splits();
        assertThat(splits).hasSize(1);
        try (RecordReader<InternalRow> reader = builder.newRead().createReader(splits.get(0))) {
            RecordReader.RecordIterator<InternalRow> batch = reader.readBatch();
            assertThat(batch).isInstanceOf(FileRecordIterator.class);
            batch.releaseBatch();
        }
    }

    @Test
    public void testIncrementalReadWithoutVectorProjectionKeepsAllRowIds() throws Exception {
        createTableWithBlobAndVector();
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("b"), blobs("b0", "b1", "b2", "b3"));
        updateVectors(2, Collections.singletonList("u"), vectors(12, 2));

        ReadBuilder builder = incrementalRead(table, base, base + 2);
        assertThat(
                        readProjected(
                                builder.withReadType(
                                        RowType.of(
                                                table.rowType().getField("id"),
                                                SpecialFields.ROW_ID)),
                                row -> {
                                    assertThat(row.isNullAt(0)).isTrue();
                                    return row.getLong(1);
                                }))
                .containsExactly(0L, 1L, 2L, 3L);
        assertThat(
                        readProjected(
                                builder.withReadType(RowType.of(SpecialFields.ROW_ID)),
                                row -> row.getLong(0)))
                .containsExactly(0L, 1L, 2L, 3L);
    }

    @Test
    public void testIncrementalBlobReadWithUnprojectedVectorAndNoNormalFile() throws Exception {
        createTableWithBlobAndVector();
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("u"), vectors(10, 3));
        updateVectors(1, Collections.singletonList("b"), blobs("b1", "b2", "b3"));

        ReadBuilder builder = incrementalRead(table, base, base + 2);
        assertThat(
                        readProjected(
                                builder.withReadType(
                                        RowType.of(
                                                table.rowType().getField("b"),
                                                SpecialFields.ROW_ID)),
                                row ->
                                        (row.isNullAt(0)
                                                        ? null
                                                        : new String(
                                                                row.getBlob(0).toData(),
                                                                StandardCharsets.UTF_8))
                                                + "@"
                                                + row.getLong(1)))
                .containsExactly("null@0", "b1@1", "b2@2", "b3@3");
        assertThat(readProjected(builder.withProjection(new int[0]), row -> true)).hasSize(4);
    }

    @Test
    public void testIncrementalReadDoesNotAlignUnprojectedVectorWithFullRangeVector()
            throws Exception {
        createTableWithBlobAndVector();
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn("v", DataTypes.VECTOR(2, DataTypes.FLOAT())),
                false);
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("u"), vectors(10, 4));
        updateVectors(2, Collections.singletonList("v"), vectors(22, 2));

        ReadBuilder builder = incrementalRead(table, base, base + 2);
        List<Split> splits =
                builder.withReadType(
                                RowType.of(
                                        table.rowType().getField("u"),
                                        table.rowType().getField("v")))
                        .newScan()
                        .plan()
                        .splits();
        assertThat(splits).hasSize(1);
        assertVectorRows(
                builder.withReadType(
                                RowType.of(table.rowType().getField("u"), SpecialFields.ROW_ID))
                        .newRead()
                        .createReader(splits.get(0)),
                "10.0@0",
                "11.0@1",
                "12.0@2",
                "13.0@3");
    }

    @Test
    public void testIncrementalReadRejectsMissingRequiredFieldWithoutAProvider() throws Exception {
        createTableWithBlobAndVector(true);
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("b"), blobs("b0", "b1", "b2", "b3"));
        updateVectors(2, Collections.singletonList("u"), vectors(12, 2));

        ReadBuilder builder =
                incrementalRead(table, base, base + 2)
                        .withReadType(
                                RowType.of(
                                        table.rowType().getField("id"),
                                        table.rowType().getField("u"),
                                        SpecialFields.ROW_ID));
        List<Split> splits = builder.newScan().plan().splits();
        assertThat(splits).hasSize(1);
        IndexedSplit prefix =
                new IndexedSplit(
                        (DataSplit) splits.get(0),
                        Collections.singletonList(new Range(0, 1)),
                        null);
        assertThatThrownBy(
                        () -> {
                            try (RecordReader<InternalRow> reader =
                                    builder.newRead().createReader(prefix)) {
                                reader.forEachRemaining(row -> {});
                            }
                        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("id")
                .hasMessageContaining("is not null but can't find any file contains it");
    }

    private static void replaceJsonLine(
            FileStoreTable table, DataFileMeta file, int lineIndex, String badLine)
            throws IOException {
        Path path =
                table.store()
                        .pathFactory()
                        .createDataFilePathFactory(BinaryRow.EMPTY_ROW, 0)
                        .toPath(file);
        List<String> lines = new ArrayList<>();
        try (BufferedReader reader =
                new BufferedReader(
                        new InputStreamReader(
                                table.fileIO().newInputStream(path), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                lines.add(line);
            }
        }
        assertThat(lines).hasSize((int) file.rowCount());
        lines.set(lineIndex, badLine);
        table.fileIO().overwriteFileUtf8(path, String.join("\n", lines) + "\n");
    }

    @ParameterizedTest
    @ValueSource(strings = {"{not-valid-json", "null"})
    public void testJsonIgnoreParseErrorsAlignsBlobAndVectorByRowId(String badLine)
            throws Exception {
        createTableWithBlobAndVector();
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("u"), vectors(10, 4));
        updateVectors(2, Collections.singletonList("b"), blobs("b2", "b3"));

        // Corrupt the second JSON line (row 1) of the vector file.
        List<Split> splits =
                incrementalBlobAndVectorRead(table, base, base + 2).newScan().plan().splits();
        assertThat(splits).hasSize(1);
        DataFileMeta vectorFile =
                ((DataSplit) splits.get(0))
                        .dataFiles().stream()
                                .filter(file -> !isBlobFile(file.fileName()))
                                .findFirst()
                                .get();
        replaceJsonLine(table, vectorFile, 1, badLine);

        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.INCREMENTAL_BETWEEN.key(), base + "," + (base + 2));
        options.put("json.ignore-parse-errors", "true");
        FileStoreTable ignoreParseTable = table.copy(options);

        ReadBuilder readBuilder =
                ignoreParseTable
                        .newReadBuilder()
                        .withReadType(
                                RowType.of(
                                        table.rowType().getField("b"),
                                        table.rowType().getField("u"),
                                        SpecialFields.ROW_ID));
        assertBlobAndVectorRows(
                readBuilder.newRead().createReader(readBuilder.newScan().plan()),
                "null@10.0@0",
                "b2@12.0@2",
                "b3@13.0@3");

        ReadBuilder withSequence =
                ignoreParseTable
                        .newReadBuilder()
                        .withReadType(
                                RowType.of(
                                        table.rowType().getField("b"),
                                        table.rowType().getField("u"),
                                        SpecialFields.SEQUENCE_NUMBER));
        assertThat(
                        readProjected(
                                withSequence,
                                row ->
                                        (row.isNullAt(0)
                                                        ? "null"
                                                        : new String(
                                                                row.getBlob(0).toData(),
                                                                StandardCharsets.UTF_8))
                                                + "@"
                                                + row.getVector(1).toFloatArray()[0]
                                                + "@"
                                                + row.getLong(2)))
                .containsExactly(
                        "null@10.0@" + (base + 1),
                        "b2@12.0@" + (base + 2),
                        "b3@13.0@" + (base + 2));

        // Without json.ignore-parse-errors the line fails the read instead of shifting rows.
        ReadBuilder strict = incrementalBlobAndVectorRead(table, base, base + 2);
        assertThatThrownBy(() -> readProjected(strict, row -> row.getLong(2)))
                .hasStackTraceContaining("JSON line: " + badLine);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSingleFileMissingRequiredFieldDeferredWhenIgnoringUnreadableFile(
            boolean corrupt) throws Exception {
        createTableWithBlobAndVector(false, true);
        updateVectors(0, Collections.singletonList("b"), blobs("init0", "init1", "init2", "init3"));
        FileStoreTable table = getTableDefault();
        long base = table.latestSnapshot().get().id();
        updateVectors(0, Collections.singletonList("u"), vectors(10, 4));
        updateVectors(2, Collections.singletonList("b"), blobs("b2", "b3"));

        List<Split> splits =
                incrementalBlobAndVectorRead(table, base, base + 2).newScan().plan().splits();
        assertThat(splits).hasSize(1);
        String vectorFile =
                ((DataSplit) splits.get(0))
                        .dataFiles().stream()
                                .filter(file -> !isBlobFile(file.fileName()))
                                .findFirst()
                                .get()
                                .fileName();

        Map<String, Integer> opens = new HashMap<>();
        FileStoreTable tableWithFailure = withUnreadableFile(table, vectorFile, corrupt, opens);
        ReadBuilder fullRead = incrementalBlobAndVectorRead(tableWithFailure, base, base + 2);
        assertThat(readProjected(fullRead, row -> row.getLong(2))).isEmpty();

        // Range(0, 1) prunes the BLOB file and leaves only the unreadable vector file.
        ReadBuilder prefixRead = fullRead.withRowRanges(Collections.singletonList(new Range(0, 1)));
        List<Split> prefixSplits = prefixRead.newScan().plan().splits();
        assertThat(prefixSplits).hasSize(1);
        DataSplit prefixDataSplit =
                prefixSplits.get(0) instanceof IndexedSplit
                        ? ((IndexedSplit) prefixSplits.get(0)).dataSplit()
                        : (DataSplit) prefixSplits.get(0);
        assertThat(prefixDataSplit.dataFiles()).hasSize(1);
        opens.clear();
        assertThat(readProjected(prefixRead, row -> row.getLong(2))).isEmpty();
        assertThat(opens.get(vectorFile)).isEqualTo(1);

        // A readable single vector file with file skipping enabled must still reject the missing
        // NOT NULL BLOB field once a physical row survives.
        FileStoreTable ignoreEnabledReadable =
                table.copy(
                        Collections.singletonMap(
                                (corrupt
                                                ? CoreOptions.SCAN_IGNORE_CORRUPT_FILE
                                                : CoreOptions.SCAN_IGNORE_LOST_FILE)
                                        .key(),
                                "true"));
        ReadBuilder readablePrefix =
                incrementalBlobAndVectorRead(ignoreEnabledReadable, base, base + 2)
                        .withRowRanges(Collections.singletonList(new Range(0, 1)));
        assertThatThrownBy(() -> readProjected(readablePrefix, row -> row.getLong(2)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is not null but can't find any file contains it");
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    public void testNormalGroupIgnoredBlobVersionsKeepColumnsAligned(
            boolean corrupt, boolean separateCommits) throws Exception {
        createTableWithBlobAndVector();
        updateVectors(0, Collections.singletonList("b"), blobs("old0", "old1", "old2", "old3"));
        // Write new [0, 1] and [2, 3] in one snapshot (one max_seq group) or in two (where the
        // newest group has a synthetic gap over [0, 1]). Losing both old [0, 3] and new [0, 1]
        // drops rows 0 and 1 either way, leaving the normal file's rows 2 and 3.
        if (separateCommits) {
            updateVectors(0, Collections.singletonList("b"), blobs("new0", "new1"));
            updateVectors(2, Collections.singletonList("b"), blobs("new2", "new3"));
        } else {
            writeNewBlobsInOneSnapshot();
        }

        FileStoreTable table = getTableDefault();
        RowType readType =
                RowType.of(table.rowType().getField("id"), table.rowType().getField("b"));
        List<Split> splits =
                table.newReadBuilder().withReadType(readType).newScan().plan().splits();
        assertThat(splits).hasSize(1);
        List<DataFileMeta> dataFiles = ((DataSplit) splits.get(0)).dataFiles();
        String oldBlob =
                dataFiles.stream()
                        .filter(
                                file ->
                                        isBlobFile(file.fileName())
                                                && file.nonNullFirstRowId() == 0
                                                && file.rowCount() == 4)
                        .findFirst()
                        .get()
                        .fileName();
        String newFirstBlob =
                dataFiles.stream()
                        .filter(
                                file ->
                                        isBlobFile(file.fileName())
                                                && file.nonNullFirstRowId() == 0
                                                && file.rowCount() == 2)
                        .findFirst()
                        .get()
                        .fileName();

        LocalFileIO fileIO =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        String name = path.getName();
                        if (name.equals(oldBlob) || name.equals(newFirstBlob)) {
                            throw new IOException("Cannot open " + name);
                        }
                        return super.newInputStream(path);
                    }

                    @Override
                    public boolean exists(Path path) throws IOException {
                        String name = path.getName();
                        return (corrupt || (!name.equals(oldBlob) && !name.equals(newFirstBlob)))
                                && super.exists(path);
                    }
                };
        FileStoreTable tableWithFailures =
                FileStoreTableFactory.create(fileIO, table.location(), table.schema())
                        .copy(
                                Collections.singletonMap(
                                        (corrupt
                                                        ? CoreOptions.SCAN_IGNORE_CORRUPT_FILE
                                                        : CoreOptions.SCAN_IGNORE_LOST_FILE)
                                                .key(),
                                        "true"));
        ReadBuilder read = tableWithFailures.newReadBuilder().withReadType(readType);
        assertThat(
                        readProjected(
                                read,
                                row ->
                                        row.getInt(0)
                                                + "@"
                                                + new String(
                                                        row.getBlob(1).toData(),
                                                        StandardCharsets.UTF_8)))
                .containsExactly("2@new2", "3@new3");
    }

    private void writeNewBlobsInOneSnapshot() throws Exception {
        FileStoreTable writeTable = getTableDefault();
        BatchWriteBuilder builder = writeTable.newBatchWriteBuilder();
        List<CommitMessage> sameSeqMessages = new ArrayList<>();
        try (BatchTableWrite write1 =
                        builder.newWrite()
                                .withWriteType(
                                        writeTable
                                                .rowType()
                                                .project(Collections.singletonList("b")));
                BatchTableWrite write2 =
                        builder.newWrite()
                                .withWriteType(
                                        writeTable
                                                .rowType()
                                                .project(Collections.singletonList("b")));
                BatchTableCommit commit = builder.newCommit()) {
            for (InternalRow row : blobs("new0", "new1")) {
                write1.write(row);
            }
            for (InternalRow row : blobs("new2", "new3")) {
                write2.write(row);
            }
            long readSnapshotId = writeTable.latestSnapshot().get().id();
            List<CommitMessage> part1 = write1.prepareCommit();
            List<CommitMessage> part2 = write2.prepareCommit();
            setFirstRowId(part1, 0L);
            setFirstRowId(part2, 2L);
            sameSeqMessages.addAll(part1);
            sameSeqMessages.addAll(part2);
            commit.commit(
                    sameSeqMessages.stream()
                            .map(
                                    message ->
                                            ((CommitMessageImpl) message)
                                                    .withCheckFromSnapshot(readSnapshotId))
                            .collect(Collectors.toList()));
        }
    }

    private static <T> List<T> readProjected(ReadBuilder builder, Function<InternalRow, T> project)
            throws IOException {
        List<T> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().createReader(builder.newScan().plan())) {
            reader.forEachRemaining(row -> rows.add(project.apply(row)));
        }
        return rows;
    }

    private static void assertVectorRows(RecordReader<InternalRow> reader, String... expected)
            throws IOException {
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> closeable = reader) {
            closeable.forEachRemaining(
                    row ->
                            rows.add(
                                    (row.isNullAt(0) ? null : row.getVector(0).toFloatArray()[0])
                                            + "@"
                                            + row.getLong(1)));
        }
        assertThat(rows).containsExactly(expected);
    }

    /** Creates a table (id, b BLOB, u VECTOR) and writes id for rows [0, 3]. */
    private void createTableWithBlobAndVector() throws Exception {
        createTableWithBlobAndVector(false);
    }

    private void createTableWithBlobAndVector(boolean idRequired) throws Exception {
        createTableWithBlobAndVector(idRequired, false);
    }

    private void createTableWithBlobAndVector(boolean idRequired, boolean blobRequired)
            throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT().copy(!idRequired))
                        .column("b", DataTypes.BLOB().copy(!blobRequired))
                        .column("u", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.VECTOR_FILE_FORMAT.key(), "json")
                        .option(CoreOptions.FILE_COMPRESSION.key(), "none")
                        .build(),
                false);
        FileStoreTable table = getTableDefault();
        try (BatchTableWrite write =
                        table.newBatchWriteBuilder()
                                .newWrite()
                                .withWriteType(
                                        table.rowType().project(Collections.singletonList("id")));
                BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            for (int i = 0; i < 4; i++) {
                write.write(GenericRow.of(i));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private static ReadBuilder incrementalBlobAndVectorRead(
            FileStoreTable table, long fromSnapshot, long toSnapshot) {
        return incrementalRead(table, fromSnapshot, toSnapshot)
                .withReadType(
                        RowType.of(
                                table.rowType().getField("b"),
                                table.rowType().getField("u"),
                                SpecialFields.ROW_ID));
    }

    private static ReadBuilder incrementalRead(
            FileStoreTable table, long fromSnapshot, long toSnapshot) {
        return table.copy(
                        Collections.singletonMap(
                                CoreOptions.INCREMENTAL_BETWEEN.key(),
                                fromSnapshot + "," + toSnapshot))
                .newReadBuilder();
    }

    private static InternalRow[] vectors(float start, int count) {
        InternalRow[] rows = new InternalRow[count];
        for (int i = 0; i < count; i++) {
            rows[i] = GenericRow.of(vector(start + i));
        }
        return rows;
    }

    private static InternalRow[] blobs(String... values) {
        InternalRow[] rows = new InternalRow[values.length];
        for (int i = 0; i < values.length; i++) {
            rows[i] = GenericRow.of(new BlobData(values[i].getBytes(StandardCharsets.UTF_8)));
        }
        return rows;
    }

    private static void assertBlobAndVectorRows(
            RecordReader<InternalRow> reader, String... expected) throws IOException {
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> closeable = reader) {
            closeable.forEachRemaining(
                    row ->
                            rows.add(
                                    (row.isNullAt(0)
                                                    ? null
                                                    : new String(
                                                            row.getBlob(0).toData(),
                                                            StandardCharsets.UTF_8))
                                            + "@"
                                            + (row.isNullAt(1)
                                                    ? null
                                                    : row.getVector(1).toFloatArray()[0])
                                            + "@"
                                            + row.getLong(2)));
        }
        assertThat(rows).containsExactly(expected);
    }

    private void updateVectors(long firstRowId, List<String> columns, InternalRow... rows)
            throws Exception {
        FileStoreTable table = getTableDefault();
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        long readSnapshotId = table.latestSnapshot().get().id();
        try (BatchTableWrite writer =
                        builder.newWrite().withWriteType(table.rowType().project(columns));
                BatchTableCommit commit = builder.newCommit()) {
            for (InternalRow row : rows) {
                writer.write(row);
            }
            List<CommitMessage> messages = writer.prepareCommit();
            setFirstRowId(messages, firstRowId);
            commit.commit(
                    messages.stream()
                            .map(
                                    message ->
                                            ((CommitMessageImpl) message)
                                                    .withCheckFromSnapshot(readSnapshotId))
                            .collect(Collectors.toList()));
        }
    }

    private void compactVectorTable() throws Exception {
        FileStoreTable table = getTableDefault();
        Snapshot snapshot = table.latestSnapshot().get();
        List<CommitMessage> messages = new ArrayList<>();
        for (DataEvolutionCompactTask task :
                new DataEvolutionCompactCoordinator(table, false, false, snapshot).plan()) {
            messages.add(task.doCompact(table, commitUser));
        }
        messages.addAll(
                new DataEvolutionCompactionCommitPreparation(table, snapshot).prepare(messages));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(messages);
        }
        List<DataFileMeta> normalFiles =
                getTableDefault().store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .filter(file -> !file.fileName().contains(".vector."))
                        .collect(Collectors.toList());
        assertThat(normalFiles).hasSize(1);
        assertThat(normalFiles.get(0).nonNullRowIdRange()).isEqualTo(new Range(0, 3));
    }

    @Test
    public void testBasic() throws Exception {
        int rowNum = RANDOM.nextInt(64) + 1;

        createTableDefault();

        commitDefault(writeDataDefault(rowNum, 1));

        AtomicInteger counter = new AtomicInteger(0);

        List<DataFileMeta> filesMetas =
                getTableDefault().store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());

        List<DataEvolutionSplitRead.FieldBunch> fieldGroups =
                DataEvolutionSplitRead.splitFieldBunches(
                        filesMetas, key -> makeBlobRowType(key.writeCols(), f -> 0));

        assertThat(fieldGroups.size()).isEqualTo(3);
        assertThat(fieldGroups.get(0).files().size()).isEqualTo(1);
        assertThat(fieldGroups.get(1).files().size()).isEqualTo(1);
        assertThat(fieldGroups.get(2).files().size()).isEqualTo(1);

        readDefault(
                row -> {
                    counter.getAndIncrement();
                    InternalRow expected = rowsWritten.get(row.getInt(0));
                    assertThat(row.getString(1)).isEqualTo(expected.getString(1));
                    assertThat(row.getBlob(2)).isEqualTo(expected.getBlob(2));
                    assertThat(row.getVector(3).toFloatArray())
                            .isEqualTo(expected.getVector(3).toFloatArray());
                    assertThat(row.getInt(4)).isEqualTo(expected.getInt(4));
                });

        assertThat(counter.get()).isEqualTo(rowNum);
    }

    @Test
    public void testOmitWriteColsForAllNonDedicatedColumns() throws Exception {
        catalog.createTable(identifier(), schemaDefault(true), true);
        commitDefault(writeDataDefault(1, 1));

        List<DataFileMeta> files =
                getTableDefault().store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());
        assertThat(
                        files.stream()
                                .filter(file -> !file.fileName().contains(".vector."))
                                .filter(file -> !file.fileName().endsWith(".blob"))
                                .findFirst()
                                .get()
                                .writeCols())
                .isNull();
        assertThat(
                        files.stream()
                                .filter(file -> file.fileName().endsWith(".blob"))
                                .findFirst()
                                .get()
                                .writeCols())
                .isEqualTo(Collections.singletonList("f2"));
        assertThat(
                        files.stream()
                                .filter(file -> file.fileName().contains(".vector."))
                                .findFirst()
                                .get()
                                .writeCols())
                .isEqualTo(Collections.singletonList("f3"));

        AtomicInteger count = new AtomicInteger();
        readDefault(row -> count.incrementAndGet());
        assertThat(count.get()).isEqualTo(1);
    }

    @Test
    public void testMultiBatch() throws Exception {
        int rowNum = (RANDOM.nextInt(64) + 1) * 2;

        createTableDefault();

        commitDefault(writeDataDefault(rowNum / 2, 2));

        AtomicInteger counter = new AtomicInteger(0);

        List<DataFileMeta> filesMetas =
                getTableDefault().store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());

        List<List<DataFileMeta>> batches = DataEvolutionSplitRead.mergeRangesAndSort(filesMetas);
        assertThat(batches.size()).isEqualTo(2);
        for (List<DataFileMeta> batch : batches) {
            List<DataEvolutionSplitRead.FieldBunch> fieldGroups =
                    DataEvolutionSplitRead.splitFieldBunches(
                            batch, file -> makeBlobRowType(file.writeCols(), f -> 0));
            assertThat(fieldGroups.size()).isEqualTo(3);
            assertThat(fieldGroups.get(0).files().size()).isEqualTo(1);
            assertThat(fieldGroups.get(1).files().size()).isEqualTo(1);
            assertThat(fieldGroups.get(2).files().size()).isEqualTo(1);
        }

        readDefault(
                row -> {
                    counter.getAndIncrement();
                    InternalRow expected = rowsWritten.get(row.getInt(0));
                    assertThat(row.getString(1)).isEqualTo(expected.getString(1));
                    assertThat(row.getBlob(2)).isEqualTo(expected.getBlob(2));
                    assertThat(row.getVector(3).toFloatArray())
                            .isEqualTo(expected.getVector(3).toFloatArray());
                    assertThat(row.getInt(4)).isEqualTo(expected.getInt(4));
                });
        assertThat(counter.get()).isEqualTo(rowNum);
    }

    @Test
    public void testRolling() throws Exception {
        // 100k vector-store data would create 1 normal, 1 blob, and 3 vector-store files
        int rowNum = 100 * 1000 * 3;

        createTableDefault();

        commitDefault(writeDataDefault(rowNum / 3, 3));

        AtomicInteger counter = new AtomicInteger(0);

        List<DataFileMeta> filesMetas =
                getTableDefault().store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());

        List<List<DataFileMeta>> batches = DataEvolutionSplitRead.mergeRangesAndSort(filesMetas);
        assertThat(batches.size()).isEqualTo(3);
        for (List<DataFileMeta> batch : batches) {
            List<DataEvolutionSplitRead.FieldBunch> fieldGroups =
                    DataEvolutionSplitRead.splitFieldBunches(
                            batch, file -> makeBlobRowType(file.writeCols(), f -> 0));
            assertThat(fieldGroups.size()).isEqualTo(3);
            assertThat(fieldGroups.get(0).files().size()).isEqualTo(1);
            assertThat(fieldGroups.get(1).files().size()).isEqualTo(1);
            assertThat(fieldGroups.get(2).files().size()).isEqualTo(3);
        }

        readDefault(
                row -> {
                    counter.getAndIncrement();
                    InternalRow expected = rowsWritten.get(row.getInt(0));
                    assertThat(row.getString(1)).isEqualTo(expected.getString(1));
                    assertThat(row.getBlob(2)).isEqualTo(expected.getBlob(2));
                    assertThat(row.getVector(3).toFloatArray())
                            .isEqualTo(expected.getVector(3).toFloatArray());
                    assertThat(row.getInt(4)).isEqualTo(expected.getInt(4));
                });

        assertThat(counter.get()).isEqualTo(rowNum);
    }

    @Test
    public void testWithoutBlob() throws Exception {
        // 100k vector-store data would create 1 normal, 1 blob, and 3 vector-store files
        int rowNum = 100 * 1000 * 3;

        catalog.createTable(identifier(), schemaWithoutBlob(), true);

        commitDefault(writeDataWithoutBlob(rowNum / 3, 3));

        AtomicInteger counter = new AtomicInteger(0);

        List<DataFileMeta> filesMetas =
                getTableDefault().store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());

        List<List<DataFileMeta>> batches = DataEvolutionSplitRead.mergeRangesAndSort(filesMetas);
        assertThat(batches.size()).isEqualTo(3);
        for (List<DataFileMeta> batch : batches) {
            List<DataEvolutionSplitRead.FieldBunch> fieldGroups =
                    DataEvolutionSplitRead.splitFieldBunches(
                            batch, file -> makeBlobRowType(file.writeCols(), f -> 0));
            assertThat(fieldGroups.size()).isEqualTo(2);
            assertThat(fieldGroups.get(0).files().size()).isEqualTo(1);
            assertThat(fieldGroups.get(1).files().size()).isEqualTo(3);
        }

        readDefault(
                row -> {
                    counter.getAndIncrement();
                    InternalRow expected = rowsWritten.get(row.getInt(0));
                    assertThat(row.getString(1)).isEqualTo(expected.getString(1));
                    assertThat(row.getVector(2).toFloatArray())
                            .isEqualTo(expected.getVector(3).toFloatArray());
                    assertThat(row.getInt(3)).isEqualTo(expected.getInt(4));
                });

        assertThat(counter.get()).isEqualTo(rowNum);
    }

    @Override
    protected Schema schemaDefault() {
        return schemaDefault(false);
    }

    private Schema schemaDefault(boolean optimizeWriteCols) {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.BLOB());
        schemaBuilder.column("f3", DataTypes.VECTOR(VECTOR_DIM, DataTypes.FLOAT()));
        schemaBuilder.column("f4", DataTypes.INT());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "2 MB");
        schemaBuilder.option(CoreOptions.VECTOR_TARGET_FILE_SIZE.key(), "4 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.VECTOR_FIELD.key(), "f3");
        schemaBuilder.option(CoreOptions.VECTOR_FILE_FORMAT.key(), "json");
        schemaBuilder.option(CoreOptions.FILE_COMPRESSION.key(), "none");
        if (optimizeWriteCols) {
            schemaBuilder.option(
                    CoreOptions.DATA_EVOLUTION_WRITE_COLS_OPTIMIZATION_ENABLED.key(), "true");
        }
        return schemaBuilder.build();
    }

    private Schema schemaWithoutBlob() {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("f0", DataTypes.INT());
        schemaBuilder.column("f1", DataTypes.STRING());
        schemaBuilder.column("f2", DataTypes.VECTOR(VECTOR_DIM, DataTypes.FLOAT()));
        schemaBuilder.column("f3", DataTypes.INT());
        schemaBuilder.option(CoreOptions.TARGET_FILE_SIZE.key(), "2 MB");
        schemaBuilder.option(CoreOptions.VECTOR_TARGET_FILE_SIZE.key(), "4 MB");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.VECTOR_FIELD.key(), "f2");
        schemaBuilder.option(CoreOptions.VECTOR_FILE_FORMAT.key(), "json");
        schemaBuilder.option(CoreOptions.FILE_COMPRESSION.key(), "none");
        return schemaBuilder.build();
    }

    protected List<CommitMessage> writeDataWithoutBlob(int size, int times) throws Exception {
        Table table = getTableDefault();
        List<CommitMessage> messages = new ArrayList<>();
        for (int time = 0; time < times; time++) {
            StreamWriteBuilder builder = table.newStreamWriteBuilder();
            builder.withCommitUser(commitUser);
            try (StreamTableWrite streamTableWrite = builder.newWrite()) {
                for (int j = 0; j < size; j++) {
                    InternalRow row = dataDefault(time, j);
                    streamTableWrite.write(
                            GenericRow.of(
                                    row.getInt(0),
                                    row.getString(1),
                                    row.getVector(3),
                                    row.getInt(4)));
                }
                messages.addAll(streamTableWrite.prepareCommit(false, Long.MAX_VALUE));
            }
        }
        return messages;
    }

    @Override
    protected InternalRow dataDefault(int time, int size) {
        byte[] stringBytes = new byte[1];
        RANDOM.nextBytes(stringBytes);
        byte[] blobBytes = new byte[1];
        RANDOM.nextBytes(blobBytes);
        byte[] vectorBytes = new byte[VECTOR_DIM];
        RANDOM.nextBytes(vectorBytes);
        float[] vector = new float[VECTOR_DIM];
        for (int i = 0; i < VECTOR_DIM; i++) {
            vector[i] = vectorBytes[i];
        }
        int id = uniqueIdGen.getAndIncrement();
        InternalRow row =
                GenericRow.of(
                        id,
                        BinaryString.fromBytes(stringBytes),
                        new BlobData(blobBytes),
                        BinaryVector.fromPrimitiveArray(vector),
                        RANDOM.nextInt(32) + 1);
        rowsWritten.put(id, row);
        return row;
    }

    private static RowType makeBlobRowType(
            List<String> fieldNames, Function<String, Integer> fieldIdFunc) {
        List<DataField> fields = new ArrayList<>();
        if (fieldNames == null) {
            fieldNames = Collections.emptyList();
        }
        for (String fieldName : fieldNames) {
            int fieldId = fieldIdFunc.apply(fieldName);
            DataField blobField = new DataField(fieldId, fieldName, DataTypes.BLOB());
            fields.add(blobField);
        }
        return new RowType(fields);
    }
}
