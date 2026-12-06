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
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.ManifestAvroWriter;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ProjectedManifestEntry;
import org.apache.paimon.manifest.ProjectedManifestEntry.Projection;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.ProjectedRow;
import org.apache.paimon.utils.Triple;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static java.util.Collections.singletonList;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Removes selected value statistics using the existing sparse-statistics representation. */
class ManifestStatsRewriter {

    private static final Projection STATS_PROBE_PROJECTION =
            Projection.create(
                    new RowType(
                            false,
                            singletonList(
                                    ManifestEntry.MANIFEST_ROW_TYPE
                                            .getField(ManifestEntry.FILE)
                                            .newType(
                                                    DataFileMeta.SCHEMA.project(
                                                            DataFileMeta.SCHEMA_ID,
                                                            DataFileMeta.WRITE_COLS,
                                                            DataFileMeta.VALUE_STATS_COLS,
                                                            DataFileMeta.VALUE_STATS)))));
    private static final Projection FULL_ENTRY_PROJECTION =
            Projection.create(ManifestEntry.MANIFEST_ROW_TYPE);

    private final Set<Integer> dropFieldIds = new HashSet<>();
    private final Function<Long, TableSchema> schemaLoader;
    private final Map<Pair<Long, List<String>>, RowType> fileTypes = new HashMap<>();
    private final Map<Triple<Long, List<String>, List<String>>, StatsProjection> projections =
            new HashMap<>();

    ManifestStatsRewriter(
            TableSchema schema, List<String> columns, Function<Long, TableSchema> schemaLoader) {
        // Primary-key compaction relies on TTL column statistics. A schema-only commit can
        // enable TTL between validation and snapshot publication on a lockless catalog.
        checkArgument(
                schema.primaryKeys().isEmpty(),
                "Dropping manifest column statistics is only supported for append tables.");
        this.schemaLoader = schemaLoader;
        Map<String, DataField> fields = schema.nameToFieldMap();
        for (String column : columns) {
            checkArgument(
                    column != null && !column.trim().isEmpty(), "Stats column cannot be empty.");
            String name = column.trim();
            DataField field = fields.get(name);
            checkArgument(field != null, "Unknown stats column '%s'.", name);
            checkArgument(
                    !SpecialFields.isSystemField(field.id()), "Cannot drop system column stats.");
            dropFieldIds.add(field.id());
        }
    }

    List<ManifestFileMeta> rewrite(
            List<ManifestFileMeta> manifests,
            ManifestFile manifestFile,
            List<ManifestFileMeta> newFilesForAbort)
            throws Exception {
        List<ManifestFileMeta> result = new ArrayList<>();
        // Compaction can retain large add-only manifests or copy encoded blocks. Probe only the
        // file stats so unchanged manifests need no full entry decoding or temporary writes.
        for (ManifestFileMeta manifest : manifests) {
            if (!hasStatsToDrop(manifest, manifestFile)) {
                result.add(manifest);
                continue;
            }
            ManifestAvroWriter writer = manifestFile.createAvroWriter();
            boolean changed = false;
            try {
                try (CloseableIterator<ProjectedManifestEntry> entries =
                        manifestFile.scan(manifest.fileName(), FULL_ENTRY_PROJECTION)) {
                    while (entries.hasNext()) {
                        ManifestEntry entry = entries.next();
                        DataFileMeta file = entry.file();
                        DataFileMeta rewritten = rewrite(file);
                        if (rewritten != file) {
                            entry =
                                    ManifestEntry.create(
                                            entry.kind(),
                                            entry.partition(),
                                            entry.bucket(),
                                            entry.totalBuckets(),
                                            rewritten);
                            changed = true;
                        }
                        // Retain entry order, including any manifest sort order. Do not retain
                        // decoded input entries after the writer has consumed them.
                        writer.write(entry);
                    }
                }
                writer.close();
                if (changed) {
                    result.addAll(writer.result());
                    newFilesForAbort.addAll(writer.result());
                } else {
                    // Retain the original manifest if no entry was rewritten.
                    writer.abort();
                    result.add(manifest);
                }
            } catch (Exception | Error failure) {
                writer.abort(failure);
                throw failure;
            }
        }
        return result;
    }

    private boolean hasStatsToDrop(ManifestFileMeta manifest, ManifestFile manifestFile)
            throws Exception {
        try (CloseableIterator<ProjectedManifestEntry> entries =
                manifestFile.scan(manifest.fileName(), STATS_PROBE_PROJECTION)) {
            while (entries.hasNext()) {
                DataFileMeta file = entries.next().file();
                if (file.valueStats().minValues().getFieldCount() > 0
                        && statsProjection(file).dropsRequestedStats) {
                    return true;
                }
            }
        }
        return false;
    }

    DataFileMeta rewrite(DataFileMeta file) {
        SimpleStats stats = file.valueStats();
        if (stats.minValues().getFieldCount() == 0) {
            return file;
        }
        StatsProjection projection = statsProjection(file);
        if (!projection.dropsRequestedStats) {
            return file;
        }

        Long[] nullCounts = new Long[projection.indices.length];
        for (int i = 0; i < nullCounts.length; i++) {
            int index = projection.indices[i];
            nullCounts[i] =
                    stats.nullCounts().isNullAt(index) ? null : stats.nullCounts().getLong(index);
        }
        SimpleStats rewritten =
                new SimpleStats(
                        projection
                                .serializer
                                .toBinaryRow(
                                        ProjectedRow.from(projection.indices)
                                                .replaceRow(stats.minValues()))
                                .copy(),
                        projection
                                .serializer
                                .toBinaryRow(
                                        ProjectedRow.from(projection.indices)
                                                .replaceRow(stats.maxValues()))
                                .copy(),
                        BinaryArray.fromLongArray(nullCounts));

        return DataFileMeta.create(
                file.fileName(),
                file.fileSize(),
                file.rowCount(),
                file.minKey(),
                file.maxKey(),
                file.keyStats(),
                rewritten,
                file.minSequenceNumber(),
                file.maxSequenceNumber(),
                file.schemaId(),
                file.level(),
                file.extraFiles(),
                file.creationTime(),
                file.deleteRowCount().orElse(null),
                file.embeddedIndex(),
                file.fileSource().orElse(null),
                projection.columns,
                file.externalPath().orElse(null),
                file.firstRowId(),
                file.writeCols(),
                file.writeColsSequences());
    }

    private StatsProjection statsProjection(DataFileMeta file) {
        // Cache the final projection to avoid resolving explicit stats columns for every entry.
        return projections.computeIfAbsent(
                Triple.of(file.schemaId(), file.writeCols(), file.valueStatsCols()),
                key -> {
                    RowType fileType =
                            fileTypes.computeIfAbsent(Pair.of(key.f0, key.f1), this::fileType);
                    return project(key.f2 == null ? fileType : fileType.project(key.f2));
                });
    }

    private RowType fileType(Pair<Long, List<String>> key) {
        TableSchema schema = schemaLoader.apply(key.getLeft());
        List<String> writeCols = key.getRight();
        // Compacted append files may physically store row-tracking fields absent from the schema.
        if (writeCols != null
                && (writeCols.contains(SpecialFields.ROW_ID.name())
                        || writeCols.contains(SpecialFields.SEQUENCE_NUMBER.name()))) {
            schema =
                    schema.copy(
                            SpecialFields.rowTypeWithRowTracking(
                                            schema.logicalRowType(), true, true)
                                    .getFields());
        }
        return schema.dataFileSchema(writeCols).logicalRowType();
    }

    private StatsProjection project(RowType statsType) {
        boolean dropsRequestedStats = false;
        List<Integer> indices = new ArrayList<>();
        List<DataField> fields = new ArrayList<>();
        for (int i = 0; i < statsType.getFieldCount(); i++) {
            DataField field = statsType.getFields().get(i);
            if (dropFieldIds.contains(field.id())) {
                dropsRequestedStats = true;
            } else if (!SpecialFields.isSystemField(field.id())) {
                // Older readers resolve explicit stats names against the table schema.
                indices.add(i);
                // Stats values may be unknown even for a non-nullable data column.
                fields.add(field.newType(field.type().copy(true)));
            }
        }
        return new StatsProjection(
                dropsRequestedStats,
                indices.stream().mapToInt(Integer::intValue).toArray(),
                new RowType(fields));
    }

    private static class StatsProjection {
        private final boolean dropsRequestedStats;
        private final int[] indices;
        private final List<String> columns;
        private final InternalRowSerializer serializer;

        private StatsProjection(boolean dropsRequestedStats, int[] indices, RowType rowType) {
            this.dropsRequestedStats = dropsRequestedStats;
            this.indices = indices;
            this.columns =
                    rowType.getFields().stream().map(DataField::name).collect(Collectors.toList());
            this.serializer = new InternalRowSerializer(rowType);
        }
    }
}
