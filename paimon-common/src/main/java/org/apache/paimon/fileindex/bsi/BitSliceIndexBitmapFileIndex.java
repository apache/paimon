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

package org.apache.paimon.fileindex.bsi;

import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fileindex.FileIndexReader;
import org.apache.paimon.fileindex.FileIndexResult;
import org.apache.paimon.fileindex.FileIndexWriter;
import org.apache.paimon.fileindex.FileIndexer;
import org.apache.paimon.fileindex.bitmap.BitmapIndexResult;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeDefaultVisitor;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TimeType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.TinyIntType;
import org.apache.paimon.utils.BitSliceIndexRoaringBitmap;
import org.apache.paimon.utils.RoaringBitmap32;

import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;

/** implementation of BSI file index. */
public class BitSliceIndexBitmapFileIndex implements FileIndexer {

    public static final int VERSION_1 = 1;

    private final DataType dataType;

    public BitSliceIndexBitmapFileIndex(DataType dataType) {
        this.dataType = dataType;
    }

    @Override
    public FileIndexWriter createWriter() {
        return new Writer(dataType);
    }

    @Override
    public FileIndexReader createReader(SeekableInputStream inputStream, int start, int length) {
        return createReader(inputStream, (long) start, (long) length);
    }

    @Override
    public FileIndexReader createReader(SeekableInputStream inputStream, long start, long length) {
        try {
            inputStream.seek(start);
            DataInput input = new DataInputStream(inputStream);
            byte version = input.readByte();
            if (version > VERSION_1) {
                throw new RuntimeException(
                        String.format(
                                "read bsi index file fail, "
                                        + "your plugin version is lower than %d",
                                version));
            }

            int rowNumber = input.readInt();

            boolean hasPositive = input.readBoolean();
            BitSliceIndexRoaringBitmap positive =
                    hasPositive
                            ? BitSliceIndexRoaringBitmap.map(input)
                            : BitSliceIndexRoaringBitmap.EMPTY;

            boolean hasNegative = input.readBoolean();
            BitSliceIndexRoaringBitmap negative =
                    hasNegative
                            ? BitSliceIndexRoaringBitmap.map(input)
                            : BitSliceIndexRoaringBitmap.EMPTY;

            Reader reader = new Reader(dataType, rowNumber, positive, negative);
            return valuesAreTruncated(dataType) ? new TruncatedValueReader(reader) : reader;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Whether the value mapper loses information for this type. TIMESTAMP above microsecond
     * precision is mapped with {@link Timestamp#toMicros()}, so two values that differ only below a
     * microsecond share one indexed value.
     */
    private static boolean valuesAreTruncated(DataType dataType) {
        if (dataType instanceof TimestampType) {
            return ((TimestampType) dataType).getPrecision() > 6;
        }
        if (dataType instanceof LocalZonedTimestampType) {
            return ((LocalZonedTimestampType) dataType).getPrecision() > 6;
        }
        return false;
    }

    private static class Writer extends FileIndexWriter {

        private final Function<Object, Long> valueMapper;
        private final StatsCollectList collector;

        public Writer(DataType dataType) {
            this.valueMapper = getValueMapper(dataType);
            this.collector = new StatsCollectList();
        }

        @Override
        public void write(Object key) {
            collector.add(valueMapper.apply(key));
        }

        @Override
        public byte[] serializedBytes() {
            try {
                ByteArrayOutputStream bos = new ByteArrayOutputStream();
                DataOutput out = new DataOutputStream(bos);

                BitSliceIndexRoaringBitmap.Appender positive =
                        collector.hasPositive
                                ? new BitSliceIndexRoaringBitmap.Appender(
                                        collector.positiveMin, collector.positiveMax)
                                : null;
                BitSliceIndexRoaringBitmap.Appender negative =
                        collector.hasNegative
                                ? new BitSliceIndexRoaringBitmap.Appender(
                                        collector.negativeMin, collector.negativeMax)
                                : null;

                for (int i = 0; i < collector.values.size(); i++) {
                    Long value = collector.values.get(i);
                    if (value != null) {
                        if (value < 0) {
                            negative.append(i, Math.abs(value));
                        } else {
                            positive.append(i, value);
                        }
                    }
                }

                out.writeByte(VERSION_1);
                out.writeInt(collector.values.size());

                boolean hasPositive = positive != null && positive.isNotEmpty();
                out.writeBoolean(hasPositive);
                if (hasPositive) {
                    positive.serialize(out);
                }

                boolean hasNegative = negative != null && negative.isNotEmpty();
                out.writeBoolean(hasNegative);
                if (hasNegative) {
                    negative.serialize(out);
                }
                return bos.toByteArray();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        private static class StatsCollectList {
            private boolean hasPositive;
            private long positiveMin = Long.MAX_VALUE;
            private long positiveMax;
            private boolean hasNegative;
            private long negativeMin = Long.MAX_VALUE;
            private long negativeMax;
            // todo: Find a way to reduce the risk of out-of-memory.
            private final List<Long> values = new ArrayList<>();

            public void add(Long value) {
                values.add(value);
                if (value != null) {
                    collect(value);
                }
            }

            private void collect(long value) {
                if (value < 0) {
                    long abs = Math.abs(value);
                    hasNegative = true;
                    negativeMin = Math.min(negativeMin, abs);
                    negativeMax = Math.max(negativeMax, abs);
                } else {
                    hasPositive = true;
                    positiveMin = Math.min(positiveMin, value);
                    positiveMax = Math.max(positiveMax, value);
                }
            }
        }
    }

    private static class Reader extends FileIndexReader {

        private final int rowNumber;
        private final BitSliceIndexRoaringBitmap positive;
        private final BitSliceIndexRoaringBitmap negative;
        private final Function<Object, Long> valueMapper;

        public Reader(
                DataType dataType,
                int rowNumber,
                BitSliceIndexRoaringBitmap positive,
                BitSliceIndexRoaringBitmap negative) {
            this.rowNumber = rowNumber;
            this.positive = positive;
            this.negative = negative;
            this.valueMapper = getValueMapper(dataType);
        }

        @Override
        public FileIndexResult visitIsNull(FieldRef fieldRef) {
            return new BitmapIndexResult(
                    () -> {
                        RoaringBitmap32 bitmap =
                                RoaringBitmap32.or(positive.isNotNull(), negative.isNotNull());
                        bitmap.flip(0, rowNumber);
                        return bitmap;
                    });
        }

        @Override
        public FileIndexResult visitIsNotNull(FieldRef fieldRef) {
            return new BitmapIndexResult(
                    () -> RoaringBitmap32.or(positive.isNotNull(), negative.isNotNull()));
        }

        @Override
        public FileIndexResult visitEqual(FieldRef fieldRef, Object literal) {
            return visitIn(fieldRef, Collections.singletonList(literal));
        }

        @Override
        public FileIndexResult visitNotEqual(FieldRef fieldRef, Object literal) {
            return visitNotIn(fieldRef, Collections.singletonList(literal));
        }

        @Override
        public FileIndexResult visitIn(FieldRef fieldRef, List<Object> literals) {
            return new BitmapIndexResult(
                    () -> {
                        RoaringBitmap32 result = new RoaringBitmap32();
                        for (Object literal : literals) {
                            Long value = valueMapper.apply(literal);
                            if (value == null || value == Long.MIN_VALUE) {
                                // NULL never matches; writer cannot store Long.MIN_VALUE.
                                continue;
                            } else if (value < 0) {
                                result.or(negative.eq(Math.abs(value)));
                            } else {
                                result.or(positive.eq(value));
                            }
                        }
                        return result;
                    });
        }

        @Override
        public FileIndexResult visitNotIn(FieldRef fieldRef, List<Object> literals) {
            return new BitmapIndexResult(
                    () -> {
                        RoaringBitmap32 eq = new RoaringBitmap32();
                        for (Object literal : literals) {
                            Long value = valueMapper.apply(literal);
                            if (value == null) {
                                // SQL NOT IN (..., NULL) is UNKNOWN for all rows.
                                return new RoaringBitmap32();
                            } else if (value == Long.MIN_VALUE) {
                                continue;
                            } else if (value < 0) {
                                eq.or(negative.eq(Math.abs(value)));
                            } else {
                                eq.or(positive.eq(value));
                            }
                        }
                        RoaringBitmap32 ebm =
                                RoaringBitmap32.or(positive.isNotNull(), negative.isNotNull());
                        return RoaringBitmap32.andNot(ebm, eq);
                    });
        }

        @Override
        public FileIndexResult visitLessThan(FieldRef fieldRef, Object literal) {
            return new BitmapIndexResult(
                    () -> {
                        Long value = valueMapper.apply(literal);
                        if (value == null || value == Long.MIN_VALUE) {
                            // NULL never matches, and nothing is less than Long.MIN_VALUE.
                            return new RoaringBitmap32();
                        } else if (value < 0) {
                            return negative.gt(Math.abs(value));
                        } else {
                            return RoaringBitmap32.or(positive.lt(value), negative.isNotNull());
                        }
                    });
        }

        @Override
        public BitmapIndexResult visitLessOrEqual(FieldRef fieldRef, Object literal) {
            return new BitmapIndexResult(
                    () -> {
                        Long value = valueMapper.apply(literal);
                        if (value == null || value == Long.MIN_VALUE) {
                            // NULL never matches, and writer cannot store Long.MIN_VALUE.
                            return new RoaringBitmap32();
                        } else if (value < 0) {
                            return negative.gte(Math.abs(value));
                        } else {
                            return RoaringBitmap32.or(positive.lte(value), negative.isNotNull());
                        }
                    });
        }

        @Override
        public FileIndexResult visitGreaterThan(FieldRef fieldRef, Object literal) {
            return new BitmapIndexResult(
                    () -> {
                        Long value = valueMapper.apply(literal);
                        if (value == null) {
                            return new RoaringBitmap32();
                        } else if (value == Long.MIN_VALUE) {
                            // Everything is greater than Long.MIN_VALUE (writer cannot store it)
                            return RoaringBitmap32.or(positive.isNotNull(), negative.isNotNull());
                        } else if (value < 0) {
                            return RoaringBitmap32.or(
                                    positive.isNotNull(), negative.lt(Math.abs(value)));
                        } else {
                            return positive.gt(value);
                        }
                    });
        }

        @Override
        public BitmapIndexResult visitGreaterOrEqual(FieldRef fieldRef, Object literal) {
            return new BitmapIndexResult(
                    () -> {
                        Long value = valueMapper.apply(literal);
                        if (value == null) {
                            return new RoaringBitmap32();
                        } else if (value == Long.MIN_VALUE) {
                            // All non-null rows satisfy x >= Long.MIN_VALUE
                            return RoaringBitmap32.or(positive.isNotNull(), negative.isNotNull());
                        } else if (value < 0) {
                            return RoaringBitmap32.or(
                                    positive.isNotNull(), negative.lte(Math.abs(value)));
                        } else {
                            return positive.gte(value);
                        }
                    });
        }

        @Override
        public FileIndexResult visitBetween(FieldRef fieldRef, Object from, Object to) {
            return new BitmapIndexResult(
                    () -> {
                        if (from == null || to == null) {
                            return new RoaringBitmap32();
                        }
                        RoaringBitmap32 gte = visitGreaterOrEqual(fieldRef, from).get();
                        RoaringBitmap32 lte = visitLessOrEqual(fieldRef, to).get();
                        return RoaringBitmap32.and(gte, lte);
                    });
        }
    }

    /**
     * Reader for a column whose values the mapper truncated, so comparing a literal against the
     * indexed value cannot answer the predicate: {@code ts <> '...000000000'} would drop a row
     * whose nanoseconds differ, and {@code ts = '...'} would select it. Inheriting {@link
     * FileIndexReader}'s {@code REMAIN} for those leaves the rows to be read and filtered.
     * Null-ness survives truncation, so those two questions still come from the index.
     */
    private static class TruncatedValueReader extends FileIndexReader {

        private final Reader reader;

        public TruncatedValueReader(Reader reader) {
            this.reader = reader;
        }

        @Override
        public FileIndexResult visitIsNull(FieldRef fieldRef) {
            return reader.visitIsNull(fieldRef);
        }

        @Override
        public FileIndexResult visitIsNotNull(FieldRef fieldRef) {
            return reader.visitIsNotNull(fieldRef);
        }
    }

    public static Function<Object, Long> getValueMapper(DataType dataType) {
        return dataType.accept(
                new DataTypeDefaultVisitor<Function<Object, Long>>() {
                    @Override
                    public Function<Object, Long> visit(DecimalType decimalType) {
                        return o -> o == null ? null : ((Decimal) o).toUnscaledLong();
                    }

                    @Override
                    public Function<Object, Long> visit(TinyIntType tinyIntType) {
                        return o -> o == null ? null : ((Byte) o).longValue();
                    }

                    @Override
                    public Function<Object, Long> visit(SmallIntType smallIntType) {
                        return o -> o == null ? null : ((Short) o).longValue();
                    }

                    @Override
                    public Function<Object, Long> visit(IntType intType) {
                        return o -> o == null ? null : ((Integer) o).longValue();
                    }

                    @Override
                    public Function<Object, Long> visit(BigIntType bigIntType) {
                        return o -> o == null ? null : (Long) o;
                    }

                    @Override
                    public Function<Object, Long> visit(DateType dateType) {
                        return o -> o == null ? null : ((Integer) o).longValue();
                    }

                    @Override
                    public Function<Object, Long> visit(TimeType timeType) {
                        return o -> o == null ? null : ((Integer) o).longValue();
                    }

                    @Override
                    public Function<Object, Long> visit(TimestampType timestampType) {
                        return getTimeStampMapper(timestampType.getPrecision());
                    }

                    @Override
                    public Function<Object, Long> visit(
                            LocalZonedTimestampType localZonedTimestampType) {
                        return getTimeStampMapper(localZonedTimestampType.getPrecision());
                    }

                    @Override
                    protected Function<Object, Long> defaultMethod(DataType dataType) {
                        throw new UnsupportedOperationException(
                                dataType.asSQLString()
                                        + " type is not support to build bsi index yet.");
                    }

                    private Function<Object, Long> getTimeStampMapper(int precision) {
                        return o -> {
                            if (o == null) {
                                return null;
                            } else if (precision <= 3) {
                                return ((Timestamp) o).getMillisecond();
                            } else {
                                return ((Timestamp) o).toMicros();
                            }
                        };
                    }
                });
    }
}
