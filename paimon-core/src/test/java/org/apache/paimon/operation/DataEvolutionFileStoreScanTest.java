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

import org.apache.paimon.data.BinaryArray;
import org.apache.paimon.data.BinaryArrayWriter;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.SimpleColStats;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.DataEvolutionFileStoreScan.EvolutionStats;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.DataEvolutionArray;
import org.apache.paimon.reader.DataEvolutionRow;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.stats.SimpleStatsConverter;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.paimon.utils.DataEvolutionUtils.fileFieldIds;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link DataEvolutionFileStoreScan}. */
public class DataEvolutionFileStoreScanTest {

    private Map<Long, TableSchema> schemas;
    private Function<Long, TableSchema> scanTableSchema;

    @BeforeEach
    public void setUp() {
        schemas = new HashMap<>();
        scanTableSchema = schemas::get;
    }

    @Test
    public void testReadTypePruningKeepsAnchorAsRowRepresentative() {
        // query reads a freshly added column no file in the group writes: the group must
        // still contribute one row-count representative, and that representative is the
        // oldest full-range normal file — not group.get(0), which can be a blob file
        // covering only part of the group's row ids
        Schema schema = createSchema("v", "b");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);

        // blob file first in the group, covering only row ids [0, 1]
        ManifestEntry blob =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-blob-0.blob",
                        0L,
                        new String[] {"b"},
                        new String[] {"b"},
                        null,
                        0L,
                        0L,
                        2L);
        // normal files covering the whole group range [0, 9]; write only "v", not "c"
        ManifestEntry newer =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-newer.parquet",
                        0L,
                        new String[] {"v"},
                        new String[] {"v"},
                        null,
                        5L,
                        0L,
                        10L);
        ManifestEntry older =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-older.parquet",
                        0L,
                        new String[] {"v"},
                        new String[] {"v"},
                        null,
                        1L,
                        0L,
                        10L);

        RowType readType =
                DataTypes.ROW(
                        DataTypes.FIELD(tableSchema.highestFieldId() + 1, "c", DataTypes.INT()));

        List<ManifestEntry> pruned =
                DataEvolutionFileStoreScan.pruneByReadType(
                        Arrays.asList(blob, newer, older),
                        readType,
                        Collections.emptySet(),
                        false,
                        entry -> fileFieldIds(schemas.get(entry.file().schemaId()), entry.file()));

        assertThat(pruned)
                .extracting(e -> e.file().fileName())
                .containsExactly("data-older.parquet");
    }

    @Test
    public void testReadTypePruningKeepsAnchorWhenOnlyDedicatedFilesRemain() {
        // SELECT only a blob column: the anchor normal file does not write it, so without
        // this fix the kept list would hold the blob file alone and the reader would derive
        // the logical row range from the blob file's sub-range, dropping the rows outside
        Schema schema = createSchema("v", "b");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);

        // anchor normal file covers the whole group range [0, 9] but does not write "b"
        ManifestEntry anchorFile =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-anchor.parquet",
                        0L,
                        new String[] {"v"},
                        new String[] {"v"},
                        null,
                        1L,
                        0L,
                        10L);
        // blob file covers only row ids [0, 2]
        ManifestEntry blob =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-b-0.blob",
                        0L,
                        new String[] {"b"},
                        new String[] {"b"},
                        null,
                        5L,
                        0L,
                        3L);

        RowType readType = DataTypes.ROW(DataTypes.FIELD(1, "b", DataTypes.STRING()));

        List<ManifestEntry> pruned =
                DataEvolutionFileStoreScan.pruneByReadType(
                        Arrays.asList(anchorFile, blob),
                        readType,
                        Collections.emptySet(),
                        false,
                        entry -> fileFieldIds(schemas.get(entry.file().schemaId()), entry.file()));

        assertThat(pruned)
                .extracting(e -> e.file().fileName())
                .containsExactlyInAnyOrder("data-b-0.blob", "data-anchor.parquet");
    }

    @Test
    public void testReadTypePruningKeepsAnchorOnlyWhenNoNormalFileRemains() {
        // projection references the blob column and a normal column that a newer full-range
        // normal file writes: kept already contains a normal file, so the anchor must not
        // be pulled in just because the group has dedicated files
        Schema schema = createSchema("u", "v", "b");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);

        // anchor writes only "u", which the query does not reference
        ManifestEntry anchorFile =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-anchor.parquet",
                        0L,
                        new String[] {"u"},
                        new String[] {"u"},
                        null,
                        1L,
                        0L,
                        10L);
        ManifestEntry newer =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-newer.parquet",
                        0L,
                        new String[] {"v"},
                        new String[] {"v"},
                        null,
                        5L,
                        0L,
                        10L);
        ManifestEntry blob =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-b-0.blob",
                        0L,
                        new String[] {"b"},
                        new String[] {"b"},
                        null,
                        5L,
                        0L,
                        3L);
        RowType readType =
                DataTypes.ROW(
                        DataTypes.FIELD(1, "v", DataTypes.STRING()),
                        DataTypes.FIELD(2, "b", DataTypes.INT()));

        List<ManifestEntry> pruned =
                DataEvolutionFileStoreScan.pruneByReadType(
                        Arrays.asList(anchorFile, newer, blob),
                        readType,
                        Collections.emptySet(),
                        false,
                        entry -> fileFieldIds(schemas.get(entry.file().schemaId()), entry.file()));

        assertThat(pruned)
                .extracting(e -> e.file().fileName())
                .containsExactlyInAnyOrder("data-newer.parquet", "data-b-0.blob");
    }

    @Test
    public void testReadTypePruningKeepsAnchorEvenWhenDedicatedFilesCoverTheGroup() {
        // Two rolled blob files cover the whole group [0, 9]; the anchor is kept anyway, since only
        // its metadata is needed and the reader opens no bunch without requested fields.
        Schema schema = createSchema("v", "b");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);

        ManifestEntry anchorFile =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-anchor.parquet",
                        0L,
                        new String[] {"v"},
                        new String[] {"v"},
                        null,
                        1L,
                        0L,
                        10L);
        ManifestEntry blob0 =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-b-0.blob",
                        0L,
                        new String[] {"b"},
                        new String[] {"b"},
                        null,
                        5L,
                        0L,
                        5L);
        ManifestEntry blob5 =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-b-5.blob",
                        0L,
                        new String[] {"b"},
                        new String[] {"b"},
                        null,
                        5L,
                        5L,
                        5L);
        RowType readType = DataTypes.ROW(DataTypes.FIELD(1, "b", DataTypes.STRING()));

        List<ManifestEntry> pruned =
                DataEvolutionFileStoreScan.pruneByReadType(
                        Arrays.asList(anchorFile, blob0, blob5),
                        readType,
                        Collections.emptySet(),
                        false,
                        entry -> fileFieldIds(schemas.get(entry.file().schemaId()), entry.file()));

        assertThat(pruned)
                .extracting(e -> e.file().fileName())
                .containsExactlyInAnyOrder("data-b-0.blob", "data-b-5.blob", "data-anchor.parquet");
    }

    @Test
    public void testReadTypePruningKeepsAnchorForMultiColumnBlobs() {
        // SELECT two blob columns covering different sub-ranges: b1 over [0, 6] and b2 over [3, 9].
        // Their union spans the whole group, but each column is read as its own field bunch, so
        // the anchor is needed for b1's gap at [7, 9].
        Schema schema = createSchema("v", "b1", "b2");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);

        ManifestEntry anchorFile =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-anchor.parquet",
                        0L,
                        new String[] {"v"},
                        new String[] {"v"},
                        null,
                        1L,
                        0L,
                        10L);
        ManifestEntry b1 =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-b1-0.blob",
                        0L,
                        new String[] {"b1"},
                        new String[] {"b1"},
                        null,
                        5L,
                        0L,
                        7L);
        ManifestEntry b2 =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-b2-3.blob",
                        0L,
                        new String[] {"b2"},
                        new String[] {"b2"},
                        null,
                        5L,
                        3L,
                        7L);
        RowType readType =
                DataTypes.ROW(
                        DataTypes.FIELD(1, "b1", DataTypes.STRING()),
                        DataTypes.FIELD(2, "b2", DataTypes.STRING()));

        List<ManifestEntry> pruned =
                DataEvolutionFileStoreScan.pruneByReadType(
                        Arrays.asList(anchorFile, b1, b2),
                        readType,
                        Collections.emptySet(),
                        false,
                        entry -> fileFieldIds(schemas.get(entry.file().schemaId()), entry.file()));

        assertThat(pruned)
                .extracting(e -> e.file().fileName())
                .containsExactlyInAnyOrder(
                        "data-b1-0.blob", "data-b2-3.blob", "data-anchor.parquet");
    }

    @Test
    public void testReadTypePruningKeepsDedicatedOnlyGroup() {
        // An incremental (DELTA) scan only sees the files a snapshot added, so a group can hold two
        // blob updates over [0, 1] while its normal file stays in an earlier snapshot.
        Schema schema = createSchema("v", "b1", "b2");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);

        ManifestEntry b1 =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-b1-0.blob",
                        0L,
                        new String[] {"b1"},
                        new String[] {"b1"},
                        null,
                        5L,
                        0L,
                        2L);
        ManifestEntry b2 =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-b2-0.blob",
                        0L,
                        new String[] {"b2"},
                        new String[] {"b2"},
                        null,
                        5L,
                        0L,
                        2L);
        RowType readType =
                DataTypes.ROW(
                        DataTypes.FIELD(1, "b1", DataTypes.STRING()),
                        DataTypes.FIELD(2, "b2", DataTypes.STRING()));

        List<ManifestEntry> pruned =
                DataEvolutionFileStoreScan.pruneByReadType(
                        Arrays.asList(b1, b2),
                        readType,
                        Collections.emptySet(),
                        false,
                        entry -> fileFieldIds(schemas.get(entry.file().schemaId()), entry.file()));

        assertThat(pruned)
                .extracting(e -> e.file().fileName())
                .containsExactlyInAnyOrder("data-b1-0.blob", "data-b2-0.blob");
    }

    @Test
    public void testEvolutionStatsSingleFile() {
        Schema schema = createSchema("f0", "f1");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);

        ManifestEntry entry =
                createManifestEntry(
                        0L,
                        createSimpleStats(
                                GenericRow.of(1, BinaryString.fromString("a")),
                                GenericRow.of(5, BinaryString.fromString("z")),
                                createBinaryArray(new int[] {0, 1}),
                                new int[] {0, 1}));

        EvolutionStats result =
                DataEvolutionFileStoreScan.evolutionStats(
                        tableSchema,
                        scanTableSchema,
                        Collections.singletonList(entry),
                        new EvolutionStatsCache(),
                        Collections.emptySet());

        assertThat(result).isNotNull();
        assertThat(result.minValues()).isInstanceOf(DataEvolutionRow.class);
        assertThat(result.maxValues()).isInstanceOf(DataEvolutionRow.class);
        assertThat(result.nullCounts()).isInstanceOf(DataEvolutionArray.class);

        DataEvolutionRow minRow = (DataEvolutionRow) result.minValues();
        DataEvolutionRow maxRow = (DataEvolutionRow) result.maxValues();
        DataEvolutionArray nullCounts = (DataEvolutionArray) result.nullCounts();

        assertThat(minRow.rowNumber()).isEqualTo(1);
        assertThat(maxRow.rowNumber()).isEqualTo(1);
        assertThat(nullCounts.size()).isEqualTo(2);

        assertThat(minRow.getInt(0)).isEqualTo(1);
        assertThat(maxRow.getInt(0)).isEqualTo(5);
        assertThat(minRow.getString(1).toString()).isEqualTo("a");
        assertThat(maxRow.getString(1).toString()).isEqualTo("z");

        assertThat(nullCounts.getLong(0)).isEqualTo(0L);
        assertThat(nullCounts.getLong(1)).isEqualTo(1L);

        assertThat(minRow.getFieldCount()).isEqualTo(2);
        assertThat(maxRow.getFieldCount()).isEqualTo(2);
    }

    @Test
    public void testEvolutionStatsReusesProjectedSchema() {
        Schema schema = createSchema("f0", "f1");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);

        AtomicInteger schemaLoads = new AtomicInteger();
        Function<Long, TableSchema> countingScanTableSchema =
                schemaId -> {
                    schemaLoads.incrementAndGet();
                    return schemas.get(schemaId);
                };
        EvolutionStatsCache cache = new EvolutionStatsCache();
        ManifestEntry entry =
                createManifestEntry(
                        0L,
                        createSimpleStats(
                                GenericRow.of(1, BinaryString.fromString("a")),
                                GenericRow.of(5, BinaryString.fromString("z")),
                                createBinaryArray(new int[] {0, 1}),
                                new int[] {0, 1}));

        DataEvolutionFileStoreScan.evolutionStats(
                tableSchema,
                countingScanTableSchema,
                Collections.singletonList(entry),
                cache,
                Collections.emptySet());
        DataEvolutionFileStoreScan.evolutionStats(
                tableSchema,
                countingScanTableSchema,
                Collections.singletonList(entry),
                cache,
                Collections.emptySet());

        assertThat(schemaLoads).hasValue(1);
        assertThat(cache.size()).isEqualTo(1);
    }

    @Test
    public void testEvolutionStatsCacheSeparatesStatsProjections() {
        Schema schema = createSchema("f0", "f1");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);
        EvolutionStatsCache cache = new EvolutionStatsCache();

        ManifestEntry f0StatsEntry =
                createManifestEntryWithDifferentCols(
                        0L,
                        new String[] {"f0", "f1"},
                        new String[] {"f0"},
                        createSimpleStats(
                                GenericRow.of(1),
                                GenericRow.of(5),
                                createBinaryArray(new int[] {0}),
                                new int[] {0}));
        ManifestEntry f1StatsEntry =
                createManifestEntryWithDifferentCols(
                        0L,
                        new String[] {"f0", "f1"},
                        new String[] {"f1"},
                        createSimpleStats(
                                GenericRow.of(BinaryString.fromString("a")),
                                GenericRow.of(BinaryString.fromString("z")),
                                createBinaryArray(new int[] {0}),
                                new int[] {1}));

        EvolutionStats f0Stats =
                DataEvolutionFileStoreScan.evolutionStats(
                        tableSchema,
                        scanTableSchema,
                        Collections.singletonList(f0StatsEntry),
                        cache,
                        Collections.emptySet());
        EvolutionStats f1Stats =
                DataEvolutionFileStoreScan.evolutionStats(
                        tableSchema,
                        scanTableSchema,
                        Collections.singletonList(f1StatsEntry),
                        cache,
                        Collections.emptySet());

        DataEvolutionRow f0Min = (DataEvolutionRow) f0Stats.minValues();
        DataEvolutionRow f1Min = (DataEvolutionRow) f1Stats.minValues();
        assertThat(f0Min.getInt(0)).isEqualTo(1);
        assertThat(f0Min.isNullAt(1)).isTrue();
        assertThat(f1Min.isNullAt(0)).isTrue();
        assertThat(f1Min.getString(1).toString()).isEqualTo("a");
        assertThat(cache.size()).isEqualTo(2);
    }

    @Test
    public void testEvolutionStatsMultipleFiles() {
        Schema schema = createSchema("f0", "f1", "f2");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);
        schemas.put(1L, tableSchema.project(Arrays.asList("f0", "f2")));

        ManifestEntry entry1 =
                createManifestEntry(
                        0L,
                        createSimpleStats(
                                GenericRow.of(1, BinaryString.fromString("a"), 10),
                                GenericRow.of(3, BinaryString.fromString("c"), 30),
                                createBinaryArray(new int[] {0, 1, 0}),
                                new int[] {0, 1, 2}));

        ManifestEntry entry2 =
                createManifestEntry(
                        1L,
                        createSimpleStats(
                                GenericRow.of(2, 20),
                                GenericRow.of(4, 40),
                                createBinaryArray(new int[] {1, 2}),
                                new int[] {0, 2}),
                        "newer.parquet",
                        1L,
                        0L,
                        100L);

        List<ManifestEntry> entries = Arrays.asList(entry2, entry1);

        EvolutionStats result =
                DataEvolutionFileStoreScan.evolutionStats(
                        tableSchema,
                        scanTableSchema,
                        entries,
                        new EvolutionStatsCache(),
                        Collections.emptySet());

        assertThat(result).isNotNull();
        DataEvolutionRow minRow = (DataEvolutionRow) result.minValues();
        DataEvolutionRow maxRow = (DataEvolutionRow) result.maxValues();
        DataEvolutionArray nullCounts = (DataEvolutionArray) result.nullCounts();

        assertThat(minRow.getInt(0)).isEqualTo(2);
        assertThat(maxRow.getInt(0)).isEqualTo(4);
        assertThat(minRow.getInt(2)).isEqualTo(20);
        assertThat(maxRow.getInt(2)).isEqualTo(40);
        assertThat(minRow.getString(1).toString()).isEqualTo("a");
        assertThat(maxRow.getString(1).toString()).isEqualTo("c");
        assertThat(nullCounts.getLong(0)).isEqualTo(1L);
        assertThat(nullCounts.getLong(1)).isEqualTo(1L);
        assertThat(nullCounts.getLong(2)).isEqualTo(2L);
    }

    @Test
    public void testEvolutionStatsWithSchemaEvolution() {
        Schema baseSchema = createSchema("f0", "f1");
        TableSchema baseTableSchema = TableSchema.create(0L, baseSchema);
        schemas.put(0L, baseTableSchema);

        Schema evolvedSchema = createSchema("f0", "f1", "f2");
        TableSchema evolvedTableSchema = TableSchema.create(1L, evolvedSchema);
        schemas.put(1L, evolvedTableSchema);

        ManifestEntry entry1 =
                createManifestEntry(
                        0L,
                        createSimpleStats(
                                GenericRow.of(1, BinaryString.fromString("a")),
                                GenericRow.of(3, BinaryString.fromString("c")),
                                createBinaryArray(new int[] {0, 1}),
                                new int[] {0, 1}),
                        "base-newer.parquet",
                        1L,
                        0L,
                        100L);

        ManifestEntry entry2 =
                createManifestEntry(
                        1L,
                        createSimpleStats(
                                GenericRow.of(2, BinaryString.fromString("b"), 20),
                                GenericRow.of(4, BinaryString.fromString("d"), 40),
                                createBinaryArray(new int[] {1, 0, 1}),
                                new int[] {0, 1, 2}));

        List<ManifestEntry> entries = Arrays.asList(entry1, entry2);

        EvolutionStats result =
                DataEvolutionFileStoreScan.evolutionStats(
                        evolvedTableSchema,
                        scanTableSchema,
                        entries,
                        new EvolutionStatsCache(),
                        Collections.emptySet());

        assertThat(result).isNotNull();
        DataEvolutionRow minRow = (DataEvolutionRow) result.minValues();
        DataEvolutionRow maxRow = (DataEvolutionRow) result.maxValues();
        DataEvolutionArray nullCounts = (DataEvolutionArray) result.nullCounts();

        assertThat(minRow.getInt(0)).isEqualTo(1);
        assertThat(maxRow.getInt(0)).isEqualTo(3);

        assertThat(minRow.getString(1).toString()).isEqualTo("a");
        assertThat(maxRow.getString(1).toString()).isEqualTo("c");

        assertThat(minRow.getInt(2)).isEqualTo(20);
        assertThat(maxRow.getInt(2)).isEqualTo(40);

        assertThat(nullCounts.getLong(0)).isEqualTo(0L);
        assertThat(nullCounts.getLong(1)).isEqualTo(1L);
        assertThat(nullCounts.getLong(2)).isEqualTo(1L);
    }

    @Test
    public void testEvolutionStatsWithWriteColsNotEqualToValueStatsCols() {
        Schema schema = createSchema("f0", "f1", "f2");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);
        schemas.put(1L, tableSchema);

        ManifestEntry entry1 =
                createManifestEntryWithDifferentCols(
                        0L,
                        new String[] {"f0", "f1", "f2"},
                        new String[] {"f0", "f1"},
                        createSimpleStats(
                                GenericRow.of(1, BinaryString.fromString("a")),
                                GenericRow.of(3, BinaryString.fromString("c")),
                                createBinaryArray(new int[] {0, 1}),
                                new int[] {0, 1}),
                        1L);

        ManifestEntry entry2 =
                createManifestEntryWithDifferentCols(
                        1L,
                        new String[] {"f0", "f2"},
                        new String[] {"f0", "f2"},
                        createSimpleStats(
                                GenericRow.of(2, 20),
                                GenericRow.of(4, 40),
                                createBinaryArray(new int[] {1, 0}),
                                new int[] {0, 2}));

        List<ManifestEntry> entries = Arrays.asList(entry1, entry2);

        EvolutionStats result =
                DataEvolutionFileStoreScan.evolutionStats(
                        tableSchema,
                        scanTableSchema,
                        entries,
                        new EvolutionStatsCache(),
                        Collections.emptySet());

        assertThat(result).isNotNull();
        DataEvolutionRow minRow = (DataEvolutionRow) result.minValues();
        DataEvolutionRow maxRow = (DataEvolutionRow) result.maxValues();
        DataEvolutionArray nullCounts = (DataEvolutionArray) result.nullCounts();

        assertThat(minRow.getInt(0)).isEqualTo(1);
        assertThat(maxRow.getInt(0)).isEqualTo(3);

        assertThat(minRow.getString(1).toString()).isEqualTo("a");
        assertThat(maxRow.getString(1).toString()).isEqualTo("c");

        assertThat(minRow.isNullAt(2)).isTrue();
        assertThat(maxRow.isNullAt(2)).isTrue();

        assertThat(nullCounts.getLong(0)).isEqualTo(0L);
        assertThat(nullCounts.getLong(1)).isEqualTo(1L);
        assertThat(nullCounts.isNullAt(2)).isTrue();
    }

    @Test
    public void testEvolutionStatsSkipsStatsAfterColumnTypeChange() {
        Schema baseSchema = createSchema("f0", "f1");
        TableSchema baseTableSchema = TableSchema.create(0L, baseSchema);
        schemas.put(0L, baseTableSchema);

        Schema evolvedSchema =
                Schema.newBuilder()
                        .column("f0", DataTypes.STRING())
                        .column("f1", DataTypes.STRING())
                        .build();
        TableSchema evolvedTableSchema = TableSchema.create(1L, evolvedSchema);
        schemas.put(1L, evolvedTableSchema);

        ManifestEntry oldTypeEntry =
                createManifestEntry(
                        0L,
                        createSimpleStats(
                                GenericRow.of(10, BinaryString.fromString("a")),
                                GenericRow.of(99, BinaryString.fromString("z")),
                                createBinaryArray(new int[] {0, 0}),
                                new int[] {0, 1}));

        BinaryRow newTypeMin = new BinaryRow(2);
        BinaryRowWriter newTypeMinWriter = new BinaryRowWriter(newTypeMin);
        newTypeMinWriter.writeString(0, BinaryString.fromString("apple"));
        newTypeMinWriter.writeString(1, BinaryString.fromString("banana"));
        newTypeMinWriter.complete();
        BinaryRow newTypeMax = new BinaryRow(2);
        BinaryRowWriter newTypeMaxWriter = new BinaryRowWriter(newTypeMax);
        newTypeMaxWriter.writeString(0, BinaryString.fromString("yam"));
        newTypeMaxWriter.writeString(1, BinaryString.fromString("zebra"));
        newTypeMaxWriter.complete();
        SimpleStats newTypeStats =
                new SimpleStats(newTypeMin, newTypeMax, createBinaryArray(new int[] {0, 0}));
        ManifestEntry newTypeEntry =
                createManifestEntry(1L, newTypeStats, "new-type.parquet", 1L, 0L, 100L);

        EvolutionStats result =
                DataEvolutionFileStoreScan.evolutionStats(
                        evolvedTableSchema,
                        scanTableSchema,
                        Arrays.asList(oldTypeEntry, newTypeEntry),
                        new EvolutionStatsCache(),
                        Collections.emptySet());

        DataEvolutionRow minRow = (DataEvolutionRow) result.minValues();
        DataEvolutionRow maxRow = (DataEvolutionRow) result.maxValues();

        assertThat(minRow.getString(0).toString()).isEqualTo("apple");
        assertThat(maxRow.getString(0).toString()).isEqualTo("yam");
    }

    @Test
    public void testTypeChangedColumnMustNotPrunePreAlterFiles() {
        Schema baseSchema = createSchema("f0", "f1");
        schemas.put(0L, TableSchema.create(0L, baseSchema));

        Schema evolvedSchema =
                Schema.newBuilder()
                        .column("f0", DataTypes.BIGINT())
                        .column("f1", DataTypes.STRING())
                        .build();
        TableSchema evolvedTableSchema = TableSchema.create(1L, evolvedSchema);
        schemas.put(1L, evolvedTableSchema);

        ManifestEntry preAlterFile =
                createManifestEntry(
                        0L,
                        createSimpleStats(
                                GenericRow.of(10, BinaryString.fromString("a")),
                                GenericRow.of(99, BinaryString.fromString("z")),
                                createBinaryArray(new int[] {0, 0}),
                                new int[] {0, 1}));

        EvolutionStats result =
                DataEvolutionFileStoreScan.evolutionStats(
                        evolvedTableSchema,
                        scanTableSchema,
                        Collections.singletonList(preAlterFile),
                        new EvolutionStatsCache(),
                        Collections.emptySet());

        Predicate onChangedColumn =
                new PredicateBuilder(evolvedTableSchema.logicalRowType()).equal(0, 50L);

        boolean keepFile = result.mayMatch(onChangedColumn);

        assertThat(keepFile)
                .as("pre-ALTER file must not be pruned by a predicate on a type-changed column")
                .isTrue();
    }

    @Test
    public void testScalarStatsInDedicatedFileStayUnknown() {
        Schema schema = createSchema("f0", "f1", "f2");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);

        ManifestEntry dataEntry =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-file.parquet",
                        0L,
                        new String[] {"f0", "f1"},
                        new String[] {"f0", "f1"},
                        createSimpleStats(
                                GenericRow.of(1, BinaryString.fromString("a")),
                                GenericRow.of(3, BinaryString.fromString("c")),
                                createBinaryArray(new int[] {0, 0}),
                                new int[] {0, 1}));

        ManifestEntry vectorEntry =
                createManifestEntryWithDifferentColsAndFileName(
                        "data-file.vector.avro",
                        0L,
                        new String[] {"f2"},
                        new String[] {"f2"},
                        createSimpleStats(
                                GenericRow.of(10),
                                GenericRow.of(30),
                                createBinaryArray(new int[] {0}),
                                new int[] {2}));

        EvolutionStats result =
                DataEvolutionFileStoreScan.evolutionStats(
                        tableSchema,
                        scanTableSchema,
                        Arrays.asList(dataEntry, vectorEntry),
                        new EvolutionStatsCache(),
                        Collections.emptySet());

        DataEvolutionArray nullCounts = (DataEvolutionArray) result.nullCounts();
        assertThat(nullCounts.isNullAt(2)).isTrue();

        Predicate predicate = new PredicateBuilder(tableSchema.logicalRowType()).isNotNull(2);
        assertThat(result.mayMatch(predicate)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, 2L, 4L})
    public void testRolledVectorNullCountsWithSpanningOlderFile(long rightSequence) {
        TableSchema tableSchema = vectorSchema(0, "embedding");
        ManifestEntry left = vectorEntry(tableSchema, "left.vector.parquet", 3L, 0L, 4L, 1L);
        ManifestEntry spanning =
                vectorEntry(tableSchema, "spanning.vector.parquet", 2L, 0L, 10L, null);
        ManifestEntry right =
                vectorEntry(tableSchema, "right.vector.parquet", rightSequence, 4L, 6L, 2L);

        assertVectorNullCount(
                tableSchema, rightSequence > 2L ? 3L : null, right, left, spanning, vectorAnchor());
    }

    @Test
    public void testVectorNullCountsRequireWholeFiles() {
        TableSchema schema = vectorSchema(0, "embedding");
        ManifestEntry anchor = vectorAnchor();
        ManifestEntry full = vectorEntry(schema, "full.vector.parquet", 1L, 0L, 10L, 0L);
        ManifestEntry partial = vectorEntry(schema, "partial.vector.parquet", 2L, 3L, 3L, 0L);
        ManifestEntry tied = vectorEntry(schema, "tied.vector.parquet", 1L, 0L, 10L, 0L);

        assertVectorNullCount(schema, null, anchor, partial);
        assertVectorNullCount(schema, null, anchor, full, partial);
        assertVectorNullCount(schema, null, anchor, full, tied);
    }

    @Test
    public void testUnknownVectorCountDoesNotUseOlderStats() {
        TableSchema schema = vectorSchema(0, "embedding");
        ManifestEntry older = vectorEntry(schema, "old.vector.parquet", 1L, 0L, 10L, 0L);
        for (Long count : Arrays.asList(null, -1L, 11L)) {
            ManifestEntry latest = vectorEntry(schema, "new.vector.parquet", 2L, 0L, 10L, count);
            assertVectorNullCount(schema, null, older, latest);
        }

        SimpleStats stats = older.file().valueStats();
        for (SimpleStats missing :
                Arrays.asList(
                        SimpleStats.EMPTY_STATS,
                        new SimpleStats(
                                stats.minValues(),
                                stats.maxValues(),
                                BinaryArray.fromLongArray(new Long[0])))) {
            ManifestEntry latest =
                    createManifestEntryWithDifferentColsAndFileName(
                            "new.vector.parquet",
                            0L,
                            new String[] {"embedding"},
                            null,
                            missing,
                            2L,
                            0L,
                            10L);
            assertVectorNullCount(schema, null, older, latest);
        }
    }

    @Test
    public void testVectorCountsFollowColumnProviders() {
        TableSchema schema = vectorSchema(0, "embedding", "other", "missing");
        String[] both = {"embedding", "other"};
        String[] reversed = {"other", "embedding"};
        SimpleStats sharedStats =
                new SimpleStatsConverter(schema.logicalRowType().project(Arrays.asList(reversed)))
                        .toBinaryAllMode(
                                new SimpleColStats[] {
                                    new SimpleColStats(null, null, 10L),
                                    new SimpleColStats(null, null, 0L)
                                });
        ManifestEntry shared =
                createManifestEntryWithDifferentColsAndFileName(
                        "shared.vector.parquet", 0L, both, reversed, sharedStats, 1L, 0L, 10L);
        ManifestEntry left = vectorEntry(schema, "left.vector.parquet", 2L, 0L, 4L, 1L);
        ManifestEntry right = vectorEntry(schema, "right.vector.parquet", 2L, 4L, 6L, 2L);
        List<ManifestEntry> entries = Arrays.asList(right, vectorAnchor(), shared, left);
        EvolutionStatsCache cache = new EvolutionStatsCache();
        EvolutionStats stats =
                DataEvolutionFileStoreScan.evolutionStats(
                        schema,
                        scanTableSchema,
                        entries,
                        cache,
                        new HashSet<>(Arrays.asList(1, 2)));
        assertThat(stats.minValues().isNullAt(1)).isTrue();
        assertThat(stats.maxValues().isNullAt(2)).isTrue();
        assertThat(stats.nullCounts().getLong(1)).isEqualTo(3);
        assertThat(stats.nullCounts().getLong(2)).isEqualTo(10);
        assertThat(stats.nullCounts().getLong(3)).isEqualTo(10);

        EvolutionStats firstOnly =
                DataEvolutionFileStoreScan.evolutionStats(
                        schema, scanTableSchema, entries, cache, Collections.singleton(1));
        assertThat(firstOnly.nullCounts().getLong(1)).isEqualTo(3);
        assertThat(firstOnly.nullCounts().isNullAt(2)).isTrue();
    }

    @ParameterizedTest
    @CsvSource({
        "data.parquet,true,true",
        "data.PARQUET,false,false",
        "data.vector.parquet,false,false",
        "data.vortex,true,false"
    })
    public void testRenamedVectorWithDottedPhysicalName(
            String fileName, boolean writeParent, boolean keepGroup) {
        TableSchema historical =
                TableSchema.create(
                        0,
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column("a.b", DataTypes.VECTOR(3, DataTypes.FLOAT()))
                                .column(
                                        "a",
                                        DataTypes.ROW(DataTypes.FIELD(3, "b", DataTypes.INT())))
                                .build());
        schemas.put(0L, historical);
        TableSchema current = vectorSchema(1, "embedding");
        String[] vector = {"a.b"};
        SimpleStats stats =
                new SimpleStatsConverter(historical.logicalRowType().project(Arrays.asList(vector)))
                        .toBinaryAllMode(new SimpleColStats[] {new SimpleColStats(null, null, 0L)});
        ManifestEntry file =
                createManifestEntryWithDifferentColsAndFileName(
                        fileName,
                        0L,
                        writeParent ? new String[] {"a.b", "a"} : vector,
                        vector,
                        stats,
                        1L,
                        0L,
                        10L);
        assertVectorNullCount(current, keepGroup ? null : 0L, vectorAnchor(), file);
    }

    private TableSchema vectorSchema(long schemaId, String... vectorNames) {
        Schema.Builder builder = Schema.newBuilder().column("id", DataTypes.INT());
        for (String name : vectorNames) {
            builder.column(name, DataTypes.VECTOR(3, DataTypes.FLOAT()));
        }
        TableSchema schema = TableSchema.create(schemaId, builder.build());
        schemas.put(schemaId, schema);
        return schema;
    }

    private ManifestEntry vectorAnchor() {
        return createManifestEntryWithDifferentColsAndFileName(
                "base.parquet",
                0L,
                new String[] {"id"},
                new String[0],
                SimpleStats.EMPTY_STATS,
                0L,
                0L,
                10L);
    }

    @ParameterizedTest
    @CsvSource(
            value = {"1,0,0", "1,null,null", "2,0,null", "3,0,null"},
            nullValues = "null")
    public void testVectorStatsFollowLatestNormalFileProvider(
            long dedicatedSequence, Long inlineCount, Long expectedCount) {
        TableSchema schema = vectorSchema(0, "embedding");
        ManifestEntry older = vectorEntry(schema, "older.parquet", 0L, 0L, 10L, 10L);
        ManifestEntry latest = vectorEntry(schema, "latest.parquet", 2L, 0L, 10L, inlineCount);
        ManifestEntry vector =
                vectorEntry(schema, "dedicated.vector.parquet", dedicatedSequence, 0L, 10L, 10L);
        assertVectorNullCount(schema, expectedCount, vector, older, latest);
    }

    /** A single-column file for the first vector in the test schema. */
    private ManifestEntry vectorEntry(
            TableSchema schema,
            String fileName,
            long sequence,
            long firstRowId,
            long rowCount,
            Long nullCount) {
        String[] column = {schema.fields().get(1).name()};
        SimpleStats stats =
                new SimpleStatsConverter(schema.logicalRowType().project(Arrays.asList(column)))
                        .toBinaryAllMode(
                                new SimpleColStats[] {new SimpleColStats(null, null, nullCount)});
        return createManifestEntryWithDifferentColsAndFileName(
                fileName, schema.id(), column, null, stats, sequence, firstRowId, rowCount);
    }

    private void assertVectorNullCount(
            TableSchema schema, Long expectedNullCount, ManifestEntry... entries) {
        EvolutionStats stats =
                DataEvolutionFileStoreScan.evolutionStats(
                        schema,
                        scanTableSchema,
                        Arrays.asList(entries),
                        new EvolutionStatsCache(),
                        Collections.singleton(1));
        Long actualNullCount =
                stats.nullCounts().isNullAt(1) ? null : stats.nullCounts().getLong(1);
        assertThat(actualNullCount).isEqualTo(expectedNullCount);
    }

    @Test
    public void testNewestIncompatibleProviderIsUnknown() {
        Schema oldSchema = createSchema("f0");
        schemas.put(0L, TableSchema.create(0L, oldSchema));
        TableSchema currentSchema =
                TableSchema.create(
                        1L, Schema.newBuilder().column("f0", DataTypes.BIGINT()).build());
        schemas.put(1L, currentSchema);

        ManifestEntry compatible =
                createManifestEntry(
                        1L,
                        createSimpleStats(
                                GenericRow.of(10),
                                GenericRow.of(20),
                                createBinaryArray(new int[] {0}),
                                new int[] {0}),
                        "compatible.parquet",
                        1L,
                        0L,
                        10L);
        ManifestEntry newerIncompatible =
                createManifestEntry(
                        0L,
                        createSimpleStats(
                                GenericRow.of(100),
                                GenericRow.of(200),
                                createBinaryArray(new int[] {0}),
                                new int[] {0}),
                        "incompatible.parquet",
                        2L,
                        0L,
                        10L);

        EvolutionStats result =
                DataEvolutionFileStoreScan.evolutionStats(
                        currentSchema,
                        scanTableSchema,
                        Arrays.asList(compatible, newerIncompatible),
                        new EvolutionStatsCache(),
                        Collections.emptySet());

        assertThat(result.minValues().isNullAt(0)).isTrue();
        assertThat(result.nullCounts().isNullAt(0)).isTrue();
    }

    @Test
    public void testPartialLatestProviderIsUnknown() {
        Schema schema = createSchema("f0");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);
        SimpleStats baseStats =
                createSimpleStats(
                        GenericRow.of(0),
                        GenericRow.of(9),
                        createBinaryArray(new int[] {0}),
                        new int[] {0});
        SimpleStats partialStats =
                createSimpleStats(
                        GenericRow.of(100),
                        GenericRow.of(104),
                        createBinaryArray(new int[] {0}),
                        new int[] {0});

        EvolutionStats result =
                DataEvolutionFileStoreScan.evolutionStats(
                        tableSchema,
                        scanTableSchema,
                        Arrays.asList(
                                createManifestEntry(0L, baseStats, "base.parquet", 0L, 0L, 10L),
                                createManifestEntry(
                                        0L, partialStats, "partial.parquet", 1L, 5L, 5L)),
                        new EvolutionStatsCache(),
                        Collections.emptySet());

        assertThat(result.minValues().isNullAt(0)).isTrue();
        assertThat(result.nullCounts().isNullAt(0)).isTrue();
    }

    @Test
    public void testTiedLatestProvidersAreUnknown() {
        Schema schema = createSchema("f0");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);
        SimpleStats stats =
                createSimpleStats(
                        GenericRow.of(0),
                        GenericRow.of(9),
                        createBinaryArray(new int[] {0}),
                        new int[] {0});

        EvolutionStats result =
                DataEvolutionFileStoreScan.evolutionStats(
                        tableSchema,
                        scanTableSchema,
                        Arrays.asList(
                                createManifestEntry(0L, stats, "first.parquet", 1L, 0L, 10L),
                                createManifestEntry(0L, stats, "second.parquet", 1L, 0L, 10L)),
                        new EvolutionStatsCache(),
                        Collections.emptySet());

        assertThat(result.minValues().isNullAt(0)).isTrue();
        assertThat(result.nullCounts().isNullAt(0)).isTrue();
    }

    @Test
    public void testInvalidProviderStatsAreUnknown() {
        Schema schema = createSchema("f0");
        TableSchema tableSchema = TableSchema.create(0L, schema);
        schemas.put(0L, tableSchema);

        assertInvalidProviderStatsAreUnknown(tableSchema, 10, 10, -1);
        assertInvalidProviderStatsAreUnknown(tableSchema, 10, 10, 11);
        assertInvalidProviderStatsAreUnknown(tableSchema, null, 10, 0);
        assertInvalidProviderStatsAreUnknown(tableSchema, 10, null, 0);
        assertInvalidProviderStatsAreUnknown(tableSchema, 10, 1, 0);
        assertInvalidProviderStatsAreUnknown(tableSchema, 10, 10, 10);
    }

    private void assertInvalidProviderStatsAreUnknown(
            TableSchema tableSchema, Object min, Object max, int nullCount) {
        SimpleStats stats =
                createSimpleStats(
                        GenericRow.of(min),
                        GenericRow.of(max),
                        createBinaryArray(new int[] {nullCount}),
                        new int[] {0});
        EvolutionStats result =
                DataEvolutionFileStoreScan.evolutionStats(
                        tableSchema,
                        scanTableSchema,
                        Collections.singletonList(
                                createManifestEntry(0L, stats, "invalid.parquet", 0L, 0L, 10L)),
                        new EvolutionStatsCache(),
                        Collections.emptySet());

        assertThat(result.minValues().isNullAt(0)).isTrue();
        assertThat(result.maxValues().isNullAt(0)).isTrue();
        assertThat(result.nullCounts().isNullAt(0)).isTrue();
        Predicate predicate = new PredicateBuilder(tableSchema.logicalRowType()).equal(0, 5);
        assertThat(result.mayMatch(predicate)).isTrue();
    }

    @Test
    public void testIntersectsRowRanges() {
        List<Range> rowRanges =
                Arrays.asList(
                        new Range(20, 30), new Range(0, 10), new Range(5, 15), new Range(35, 40));
        RowRangeIndex index = RowRangeIndex.create(rowRanges);

        assertThat(index.intersects(14, 14)).isTrue();
        assertThat(index.intersects(16, 19)).isFalse();
        assertThat(index.intersects(31, 34)).isFalse();
        assertThat(index.intersects(29, 31)).isTrue();
        assertThat(index.intersects(100, 200)).isFalse();
    }

    private Schema createSchema(String... fieldNames) {
        Schema.Builder builder = Schema.newBuilder();
        for (int i = 0; i < fieldNames.length; i++) {
            if (i == 0) {
                builder.column(fieldNames[i], DataTypes.INT());
            } else if (i == 1) {
                builder.column(fieldNames[i], DataTypes.STRING());
            } else {
                builder.column(fieldNames[i], DataTypes.INT());
            }
        }
        return builder.build();
    }

    private ManifestEntry createManifestEntry(Long schemaId, SimpleStats stats) {
        return createManifestEntry(schemaId, stats, "test-file.parquet", 0L, 0L, 100L);
    }

    private ManifestEntry createManifestEntry(
            Long schemaId,
            SimpleStats stats,
            String fileName,
            long sequence,
            long firstRowId,
            long rowCount) {
        DataFileMeta fileMeta =
                DataFileMeta.create(
                        fileName,
                        100L,
                        rowCount,
                        createBinaryRow(1),
                        createBinaryRow(100),
                        stats,
                        stats,
                        sequence,
                        sequence,
                        schemaId,
                        0,
                        Collections.emptyList(),
                        null,
                        null,
                        FileSource.APPEND,
                        null,
                        null,
                        firstRowId,
                        null);

        return ManifestEntry.create(FileKind.ADD, createBinaryRow(0), 0, 0, fileMeta);
    }

    private ManifestEntry createManifestEntryWithDifferentCols(
            Long schemaId, String[] writeCols, String[] valueStatsCols, SimpleStats stats) {
        return createManifestEntryWithDifferentCols(schemaId, writeCols, valueStatsCols, stats, 0L);
    }

    private ManifestEntry createManifestEntryWithDifferentCols(
            Long schemaId,
            String[] writeCols,
            String[] valueStatsCols,
            SimpleStats stats,
            long sequence) {
        return createManifestEntryWithDifferentColsAndFileName(
                "test-file.parquet", schemaId, writeCols, valueStatsCols, stats, sequence);
    }

    private ManifestEntry createManifestEntryWithDifferentColsAndFileName(
            String fileName,
            Long schemaId,
            String[] writeCols,
            String[] valueStatsCols,
            SimpleStats stats) {
        return createManifestEntryWithDifferentColsAndFileName(
                fileName, schemaId, writeCols, valueStatsCols, stats, 0L);
    }

    private ManifestEntry createManifestEntryWithDifferentColsAndFileName(
            String fileName,
            Long schemaId,
            String[] writeCols,
            String[] valueStatsCols,
            SimpleStats stats,
            long sequence) {
        return createManifestEntryWithDifferentColsAndFileName(
                fileName, schemaId, writeCols, valueStatsCols, stats, sequence, 0L, 100L);
    }

    private ManifestEntry createManifestEntryWithDifferentColsAndFileName(
            String fileName,
            Long schemaId,
            String[] writeCols,
            String[] valueStatsCols,
            SimpleStats stats,
            long sequence,
            long firstRowId,
            long rowCount) {
        DataFileMeta fileMeta =
                DataFileMeta.create(
                        fileName,
                        100L,
                        rowCount,
                        createBinaryRow(1),
                        createBinaryRow(100),
                        stats,
                        stats,
                        sequence,
                        sequence,
                        schemaId,
                        0,
                        Collections.emptyList(),
                        null,
                        null,
                        FileSource.APPEND,
                        valueStatsCols == null
                                ? null
                                : Arrays.stream(valueStatsCols).collect(Collectors.toList()),
                        null,
                        firstRowId,
                        Arrays.stream(writeCols).collect(Collectors.toList()));

        return ManifestEntry.create(FileKind.ADD, createBinaryRow(0), 0, 0, fileMeta);
    }

    private BinaryRow createBinaryRow(int value) {
        BinaryRow row = new BinaryRow(1);
        BinaryRowWriter writer = new BinaryRowWriter(row);
        writer.writeInt(0, value);
        writer.complete();
        return row;
    }

    private BinaryArray createBinaryArray(int[] values) {
        BinaryArray array = new BinaryArray();
        BinaryArrayWriter writer = new BinaryArrayWriter(array, values.length, 8);
        for (int i = 0; i < values.length; i++) {
            writer.writeLong(i, values[i]);
        }
        writer.complete();
        return array;
    }

    private SimpleStats createSimpleStats(
            InternalRow minValues, InternalRow maxValues, BinaryArray nullCounts, int[] fields) {
        return new SimpleStats(
                convertToBinaryRow(minValues, fields),
                convertToBinaryRow(maxValues, fields),
                nullCounts);
    }

    private BinaryRow convertToBinaryRow(InternalRow row, int[] fields) {
        BinaryRow binaryRow = new BinaryRow(fields.length);
        BinaryRowWriter writer = new BinaryRowWriter(binaryRow);
        for (int i = 0; i < fields.length; i++) {
            int fieldId = fields[i];
            if (i >= row.getFieldCount() || row.isNullAt(i)) {
                writer.setNullAt(i);
            } else {
                if (fieldId == 0) {
                    writer.writeInt(i, row.getInt(i));
                } else if (fieldId == 1) {
                    writer.writeString(i, row.getString(i));
                } else {
                    writer.writeInt(i, row.getInt(i));
                }
            }
        }
        writer.complete();
        return binaryRow;
    }
}
