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

package org.apache.paimon.format.vortex;

import org.apache.paimon.arrow.vector.ArrowFormatCWriter;
import org.apache.paimon.arrow.vector.ArrowFormatWriter;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FileFormatFactory;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.format.FormatWriterFactory;
import org.apache.paimon.format.SimpleStatsExtractor;
import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.ConfigOptions;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.statistics.SimpleColStatsCollector;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BinaryType;
import org.apache.paimon.types.BlobType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeVisitor;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TimeType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.TinyIntType;
import org.apache.paimon.types.VarBinaryType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.types.VariantType;
import org.apache.paimon.types.VectorType;

import dev.vortex.arrow.ArrowAllocation;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/** Vortex {@link FileFormat}. */
public class VortexFileFormat extends FileFormat {

    public static final ConfigOption<Integer> WORKER_THREADS =
            ConfigOptions.key("vortex.worker-threads")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "Minimum number of native threads that decode and encode Vortex data "
                                    + "in the background. The pool is shared by the whole JVM "
                                    + "and only grows. With 0 threads, only the thread that "
                                    + "reads or writes a file drives the native work for it.");

    public static final ConfigOption<Boolean> COMPACT_ENCODINGS =
            ConfigOptions.key("vortex.compact-encodings")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Use compact Vortex encodings to reduce file size at the cost of read throughput.");

    /**
     * The newest edition that Paimon 2.0 and 2.1 can read. These versions read Vortex with Vortex
     * 0.73 in Java and with vortex-data 0.70 in PyPaimon.
     */
    private static final String DEFAULT_WRITE_EDITION = "core2025.10.0";

    public static final ConfigOption<String> WRITE_EDITION =
            ConfigOptions.key("vortex.write.edition")
                    .stringType()
                    .defaultValue(DEFAULT_WRITE_EDITION)
                    .withDescription(
                            "The Vortex edition that writers use. An edition sets the encodings "
                                    + "and layouts that a file can contain, and each edition has "
                                    + "a minimum Vortex version that can read it. The default, "
                                    + "core2025.10.0, is readable by Paimon 2.0 and 2.1 in "
                                    + "Java and in PyPaimon. Set a newer edition, for example core2026.08.3, "
                                    + "only after all readers of the table use a Vortex version "
                                    + "that reads it. After a file is written with a newer "
                                    + "edition, older readers cannot read it, so a roll back of "
                                    + "the readers then also needs a rewrite of these files.");

    /**
     * Each written batch becomes a native chunk and costs a native call, so small batches make
     * writes slow. The write batch memory still bounds every batch.
     */
    private static final int MIN_WRITE_BATCH_ROWS = 8192;

    static {
        System.setProperty("arrow.enable_unsafe_memory_access", "true");
    }

    private final FileFormatFactory.FormatContext formatContext;

    public VortexFileFormat(FileFormatFactory.FormatContext formatContext) {
        super("vortex");
        this.formatContext = formatContext;
    }

    @Override
    public FormatReaderFactory createReaderFactory(
            Supplier<RowType> dataSchemaSupplier,
            RowType projectedRowType,
            @Nullable List<Predicate> predicates) {
        return new VortexReaderFactory(
                dataSchemaSupplier.get(), projectedRowType, predicates, workerThreads());
    }

    @Override
    public FormatWriterFactory createWriterFactory(RowType type) {
        // A cancelled native task can release exported buffers after abort returns. Borrow the
        // process allocator so those callbacks can still release their references.
        int batchRows = Math.max(formatContext.writeBatchSize(), MIN_WRITE_BATCH_ROWS);
        long batchMemory = formatContext.writeBatchMemory().getBytes();
        return new VortexWriterFactory(
                () ->
                        new ArrowFormatCWriter(
                                ArrowFormatWriter.forBorrowedAllocator(
                                        type,
                                        batchRows,
                                        true,
                                        ArrowAllocation.rootAllocator(),
                                        batchMemory)),
                workerThreads(),
                formatContext.options().get(WRITE_EDITION),
                formatContext.options().get(COMPACT_ENCODINGS));
    }

    @Override
    public Optional<SimpleStatsExtractor> createStatsExtractor(
            RowType type, SimpleColStatsCollector.Factory[] statsCollectors) {
        return Optional.of(new VortexSimpleStatsExtractor(type, statsCollectors));
    }

    private int workerThreads() {
        return formatContext.options().get(WORKER_THREADS);
    }

    @Override
    public void validateDataFields(RowType rowType) {
        rowType.accept(new VortexRowTypeVisitor());
    }

    static class VortexRowTypeVisitor implements DataTypeVisitor<Void> {

        @Override
        public Void visit(CharType charType) {
            return null;
        }

        @Override
        public Void visit(VarCharType varCharType) {
            return null;
        }

        @Override
        public Void visit(BooleanType booleanType) {
            return null;
        }

        @Override
        public Void visit(BinaryType binaryType) {
            return null;
        }

        @Override
        public Void visit(VarBinaryType varBinaryType) {
            return null;
        }

        @Override
        public Void visit(DecimalType decimalType) {
            return null;
        }

        @Override
        public Void visit(TinyIntType tinyIntType) {
            return null;
        }

        @Override
        public Void visit(SmallIntType smallIntType) {
            return null;
        }

        @Override
        public Void visit(IntType intType) {
            return null;
        }

        @Override
        public Void visit(BigIntType bigIntType) {
            return null;
        }

        @Override
        public Void visit(FloatType floatType) {
            return null;
        }

        @Override
        public Void visit(DoubleType doubleType) {
            return null;
        }

        @Override
        public Void visit(DateType dateType) {
            return null;
        }

        @Override
        public Void visit(TimeType timeType) {
            return null;
        }

        @Override
        public Void visit(TimestampType timestampType) {
            return null;
        }

        @Override
        public Void visit(LocalZonedTimestampType localZonedTimestampType) {
            return null;
        }

        @Override
        public Void visit(VariantType variantType) {
            throw new UnsupportedOperationException(
                    "Vortex file format does not support type VARIANT");
        }

        @Override
        public Void visit(BlobType blobType) {
            throw new UnsupportedOperationException(
                    "Vortex file format does not support type BLOB");
        }

        @Override
        public Void visit(ArrayType arrayType) {
            return arrayType.getElementType().accept(this);
        }

        @Override
        public Void visit(VectorType vectorType) {
            return null;
        }

        @Override
        public Void visit(MultisetType multisetType) {
            throw new UnsupportedOperationException(
                    "Vortex file format does not support type MULTISET");
        }

        @Override
        public Void visit(MapType mapType) {
            throw new UnsupportedOperationException("Vortex file format does not support type MAP");
        }

        @Override
        public Void visit(RowType rowType) {
            for (DataField field : rowType.getFields()) {
                field.type().accept(this);
            }
            return null;
        }
    }
}
