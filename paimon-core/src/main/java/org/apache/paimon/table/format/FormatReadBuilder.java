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

package org.apache.paimon.table.format;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.FileFormatDiscover;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileRecordReader;
import org.apache.paimon.mergetree.compact.ConcatRecordReader;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.partition.PartitionUtils;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.reader.EmptyRecordReader;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.reader.ReaderSupplier;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FileUtils;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RowRangeIndex;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.paimon.partition.PartitionPredicate.createPartitionPredicate;
import static org.apache.paimon.partition.PartitionPredicate.fromPredicate;
import static org.apache.paimon.partition.PartitionPredicate.splitPartitionPredicatesAndDataPredicates;
import static org.apache.paimon.predicate.PredicateBuilder.excludePredicateWithFields;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** {@link ReadBuilder} for {@link FormatTable}. */
public class FormatReadBuilder implements ReadBuilder {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(FormatReadBuilder.class);

    private final FormatTable table;
    private RowType readType;
    private final CoreOptions options;
    @Nullable private Predicate filter;
    @Nullable private PartitionPredicate partitionFilter;
    // Keep the legacy field for Java serialization compatibility.
    @Nullable private Integer limit;
    @Nullable private Long longLimit;
    @Nullable private transient FormatTableFileIOResolver fileIOResolver;

    public FormatReadBuilder(FormatTable table) {
        this.table = table;
        this.readType = this.table.rowType();
        this.options = mergeCaseSensitive(table);
    }

    /**
     * Case-sensitivity is a catalog-level property carried by {@link CatalogContext}, not part of
     * the table options. Merge it onto the format options bus once so it flows naturally to the
     * format readers via {@link org.apache.paimon.format.FileFormatFactory.FormatContext}.
     */
    private static CoreOptions mergeCaseSensitive(FormatTable table) {
        CatalogContext ctx = table.catalogContext();
        if (ctx == null) {
            return new CoreOptions(table.options());
        }
        Options merged = new Options(table.options());
        ctx.options()
                .getOptional(CatalogOptions.CASE_SENSITIVE)
                .ifPresent(v -> merged.set(CatalogOptions.CASE_SENSITIVE, v));
        return new CoreOptions(merged);
    }

    @Override
    public String tableName() {
        return this.table.name();
    }

    @Override
    public RowType readType() {
        return this.readType;
    }

    @Override
    public ReadBuilder withFilter(Predicate predicate) {
        if (this.filter == null) {
            this.filter = predicate;
        } else {
            this.filter = PredicateBuilder.and(this.filter, predicate);
        }
        return this;
    }

    @Override
    public ReadBuilder withPartitionFilter(Map<String, String> partitionSpec) {
        if (partitionSpec != null) {
            RowType partitionType = table.rowType().project(table.partitionKeys());
            PartitionPredicate partitionPredicate =
                    fromPredicate(
                            partitionType,
                            createPartitionPredicate(
                                    partitionSpec, partitionType, table.defaultPartName()));
            withPartitionFilter(partitionPredicate);
        }
        return this;
    }

    @Override
    public ReadBuilder withPartitionFilter(PartitionPredicate partitionPredicate) {
        this.partitionFilter = partitionPredicate;
        return this;
    }

    @Override
    public ReadBuilder withReadType(RowType readType) {
        this.readType = readType;
        return this;
    }

    @Override
    public ReadBuilder withProjection(int[] projection) {
        if (projection == null) {
            return this;
        }
        return withReadType(readType().project(projection));
    }

    @Override
    public ReadBuilder withLimit(int limit) {
        this.limit = limit;
        this.longLimit = (long) limit;
        return this;
    }

    @Override
    public ReadBuilder withLimit(long limit) {
        this.longLimit = limit;
        this.limit = limit >= Integer.MIN_VALUE && limit <= Integer.MAX_VALUE ? (int) limit : null;
        return this;
    }

    @Override
    public TableScan newScan() {
        PartitionPredicate partitionFilter = this.partitionFilter;
        if (partitionFilter == null && this.filter != null && !table.partitionKeys().isEmpty()) {
            Optional<PartitionPredicate> partitionPredicateOpt =
                    splitPartitionPredicatesAndDataPredicates(
                                    filter, table.rowType(), table.partitionKeys())
                            .getLeft();
            if (partitionPredicateOpt.isPresent()) {
                partitionFilter = partitionPredicateOpt.get();
            }
        }
        return new FormatTableScan(table, partitionFilter, effectiveLimit());
    }

    @Override
    public TableRead newRead() {
        return new FormatTableRead(readType(), table.rowType(), this, filter, effectiveLimit());
    }

    @Nullable
    private Long effectiveLimit() {
        return longLimit != null ? longLimit : limit == null ? null : limit.longValue();
    }

    protected RecordReader<InternalRow> createReader(FormatDataSplit dataSplit) throws IOException {
        return createReader(dataSplit, null);
    }

    protected RecordReader<InternalRow> createReader(
            FormatDataSplit dataSplit, @Nullable ReadBatchSizer readBatchSizer) throws IOException {
        return createReader(dataSplit, readBatchSizer, readType());
    }

    protected RecordReader<InternalRow> createReader(
            FormatDataSplit dataSplit, @Nullable ReadBatchSizer readBatchSizer, RowType readType)
            throws IOException {
        // Skip pushing down partition filters to reader.
        List<Predicate> readFilters =
                excludePredicateWithFields(
                        PredicateBuilder.splitAnd(filter), new HashSet<>(table.partitionKeys()));
        RowType readRowType = getRowTypeWithoutPartition(readType, table.partitionKeys());
        Options fileOptions = new Options(options.toConfiguration().toMap());
        fileOptions.set(
                CoreOptions.FILE_FORMAT,
                FormatTablePartitionOptions.fileFormat(
                        fileOptions.toMap(),
                        dataSplit.fileFormat() == null
                                ? null
                                : Collections.singletonMap(
                                        CoreOptions.FILE_FORMAT.key(), dataSplit.fileFormat())));
        FormatReaderFactory readerFactory =
                FileFormatDiscover.of(new CoreOptions(fileOptions))
                        .discover(fileOptions.get(CoreOptions.FILE_FORMAT))
                        .createReaderFactory(
                                () ->
                                        getRowTypeWithoutPartition(
                                                table.rowType(), table.partitionKeys()),
                                readRowType,
                                readFilters);

        Pair<int[], RowType> partitionMapping =
                PartitionUtils.getPartitionMapping(
                        table.partitionKeys(), readType.getFields(), table.partitionType());

        BinaryRow partition = dataSplit.partition();
        FileIO fileIO = fileIOResolver().fileIO(dataSplit.useCatalogContextFileIO());
        List<ReaderSupplier<InternalRow>> suppliers = new ArrayList<>();
        for (FormatDataSplit.FileMeta file : dataSplit.files()) {
            suppliers.add(
                    () ->
                            createFileReader(
                                    fileIO,
                                    file,
                                    partition,
                                    readerFactory,
                                    partitionMapping,
                                    readBatchSizer,
                                    readType));
        }
        return ConcatRecordReader.create(suppliers);
    }

    private RecordReader<InternalRow> createFileReader(
            FileIO fileIO,
            FormatDataSplit.FileMeta file,
            @Nullable BinaryRow partition,
            FormatReaderFactory readerFactory,
            Pair<int[], RowType> partitionMapping,
            @Nullable ReadBatchSizer readBatchSizer,
            RowType readType)
            throws IOException {
        FormatReaderContext formatReaderContext =
                new FormatReaderContext(
                        fileIO, file.filePath(), file.fileSize(), null, readBatchSizer);
        Long length = file.length();
        if (length == null) {
            checkArgument(file.offset() == 0, "Offset must be 0.");
        }
        try {
            FileRecordReader<InternalRow> reader;
            if (length != null) {
                reader = readerFactory.createReader(formatReaderContext, file.offset(), length);
            } else {
                reader = readerFactory.createReader(formatReaderContext);
            }
            return new DataFileRecordReader(
                    readType,
                    reader,
                    options.scanIgnoreCorruptFile(),
                    options.scanIgnoreLostFile(),
                    null,
                    null,
                    PartitionUtils.create(partitionMapping, partition),
                    false,
                    null,
                    0,
                    Collections.emptyMap(),
                    null,
                    formatReaderContext.filePath());
        } catch (Exception | InternalError e) {
            // InternalError (such as ZipError) is only caught to be ignored as a corrupt file.
            if (e instanceof InternalError && !options.scanIgnoreCorruptFile()) {
                throw (InternalError) e;
            }
            Path filePath = formatReaderContext.filePath();
            // A missing file is not corrupt: keep reporting it as not found.
            FileUtils.checkExists(formatReaderContext.fileIO(), filePath);
            // Text readers fill their first buffer while being constructed, so a small or empty
            // compressed file can already fail here rather than in DataFileRecordReader.
            if (options.scanIgnoreCorruptFile()) {
                LOG.warn("Failed to create reader for file: {}, ignore exception", filePath, e);
                return new EmptyRecordReader<>();
            }
            // A split spans many files that a Format Table's writers may have written differently.
            // Naming the one that failed is the only way to tell them apart from the outside.
            throw new IOException(
                    "Failed to read file "
                            + formatReaderContext.filePath()
                            + " of table "
                            + table.fullName(),
                    e);
        }
    }

    private static RowType getRowTypeWithoutPartition(RowType rowType, List<String> partitionKeys) {
        return rowType.project(
                rowType.getFieldNames().stream()
                        .filter(name -> !partitionKeys.contains(name))
                        .collect(Collectors.toList()));
    }

    private synchronized FormatTableFileIOResolver fileIOResolver() {
        if (fileIOResolver == null) {
            fileIOResolver = new FormatTableFileIOResolver(table);
        }
        return fileIOResolver;
    }

    // ===================== Unsupported ===============================

    @Override
    public ReadBuilder withTopN(TopN topN) {
        return this;
    }

    @Override
    public ReadBuilder dropStats() {
        return this;
    }

    @Override
    public ReadBuilder withBucketFilter(Filter<Integer> bucketFilter) {
        throw new UnsupportedOperationException("Format Table does not support withBucketFilter.");
    }

    @Override
    public ReadBuilder withBucket(int bucket) {
        throw new UnsupportedOperationException("Format Table does not support withBucket.");
    }

    @Override
    public ReadBuilder withShard(int indexOfThisSubtask, int numberOfParallelSubtasks) {
        throw new UnsupportedOperationException("Format Table does not support withShard.");
    }

    @Override
    public ReadBuilder withRowRanges(List<Range> rowRanges) {
        throw new UnsupportedOperationException("Format Table does not support withRowRanges.");
    }

    @Override
    public ReadBuilder withRowRangeIndex(RowRangeIndex rowRangeIndex) {
        throw new UnsupportedOperationException("Format Table does not support withRowRangeIndex.");
    }

    @Override
    public StreamTableScan newStreamScan() {
        throw new UnsupportedOperationException("Format Table does not support stream scan.");
    }
}
