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

package org.apache.paimon.spark;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.spark.data.SparkInternalRow;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.BlobDescriptorResolvingRow;
import org.apache.paimon.utils.DateTimeUtils;
import org.apache.paimon.utils.UriReader;
import org.apache.paimon.utils.UriReaderFactory;

import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.catalyst.CatalystTypeConverters;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.catalyst.util.ArrayBasedMapData;
import org.apache.spark.sql.catalyst.util.CharVarcharUtils;
import org.apache.spark.sql.catalyst.util.GenericArrayData;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.AbstractMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TimeZone;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import scala.Function1;
import scala.collection.JavaConverters;

import static org.apache.paimon.data.BinaryString.fromString;
import static org.apache.paimon.spark.SparkTypeTest.ALL_TYPES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link SparkInternalRow}. */
public class SparkInternalRowTest {

    @TempDir java.nio.file.Path tempPath;

    @Test
    public void testDuplicateDecimalMapKeys() {
        RowType type =
                RowType.of(DataTypes.MAP(DataTypes.DECIMAL(40, 2).notNull(), DataTypes.INT()));
        Map<String, Integer> map = new LinkedHashMap<>();
        map.put("2.001", 1);
        map.put("2.002", 2);
        SparkRow row =
                new SparkRow(
                        type,
                        RowFactory.create(JavaConverters.mapAsScalaMapConverter(map).asScala()));
        assertThatThrownBy(() -> row.getMap(0).keyArray().getDecimal(0, 40, 2))
                .hasMessageContaining("Duplicate map key after conversion");

        ArrayBasedMapData data =
                new ArrayBasedMapData(
                        new GenericArrayData(
                                new Object[] {
                                    UTF8String.fromString("2.001"), UTF8String.fromString("2.002")
                                }),
                        new GenericArrayData(new int[] {1, 2}));
        SparkInternalRowWrapper internal =
                new SparkInternalRowWrapper(SparkTypeUtils.fromPaimonRowType(type), 1)
                        .replace(new GenericInternalRow(new Object[] {data}));
        assertThatThrownBy(() -> internal.getMap(0).keyArray().getDecimal(1, 40, 2))
                .hasMessageContaining("Duplicate map key after conversion");
    }

    @Test
    public void testWideDecimalFromString() {
        StructType schema = SparkTypeUtils.fromPaimonRowType(RowType.of(DataTypes.DECIMAL(39, 2)));
        SparkInternalRowWrapper row =
                new SparkInternalRowWrapper(schema, 1)
                        .replace(
                                new GenericInternalRow(new Object[] {UTF8String.fromString("10")}));
        assertThat(row.getDecimal(0, 39, 2).toString()).isEqualTo("10.00");
        assertThatThrownBy(() -> row.getDecimal(0, 39, 38))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("overflows DECIMAL(39, 38)");
    }

    @Test
    public void testCompactDecimalRead() {
        SparkInternalRow sparkRow = SparkInternalRow.create(RowType.of(DataTypes.DECIMAL(18, 2)));
        for (long value : new long[] {0L, -1L, 1230L, 999999999999999999L, -999999999999999999L}) {
            sparkRow.replace(GenericRow.of(Decimal.fromUnscaledLong(value, 18, 2)));
            org.apache.spark.sql.types.Decimal result = sparkRow.getDecimal(0, 18, 2);
            assertThat(result.toJavaBigDecimal()).isEqualTo(BigDecimal.valueOf(value, 2));
            assertThat(result.precision()).isEqualTo(18);
            assertThat(result.scale()).isEqualTo(2);
        }
    }

    @Test
    public void testDecimalReadFallback() {
        SparkInternalRow row =
                SparkInternalRow.create(
                        RowType.of(DataTypes.DECIMAL(18, 2), DataTypes.DECIMAL(38, 2)));
        BigDecimal wide = new BigDecimal("1234567890123456789012345678.90");
        row.replace(
                GenericRow.of(
                        Decimal.fromUnscaledLong(123L, 10, 1),
                        Decimal.fromBigDecimal(wide, 38, 2)));

        // A generic row can supply a decimal with a different scale. Do not reinterpret its bits.
        assertThat(row.getDecimal(0, 18, 2).toJavaBigDecimal()).isEqualTo(new BigDecimal("12.3"));
        assertThat(row.getDecimal(1, 38, 2).toJavaBigDecimal()).isEqualTo(wide);
    }

    @Test
    public void test() {
        TimeZone tz = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
        InternalRow rowData =
                GenericRow.of(
                        1,
                        fromString("jingsong"),
                        fromString("apache"),
                        fromString("paimon"),
                        22.2,
                        new GenericMap(
                                Stream.of(
                                                new AbstractMap.SimpleEntry<>(
                                                        fromString("key1"),
                                                        GenericRow.of(1.2, 2.3)),
                                                new AbstractMap.SimpleEntry<>(
                                                        fromString("key2"),
                                                        GenericRow.of(2.4, 3.5)))
                                        .collect(
                                                Collectors.toMap(
                                                        Map.Entry::getKey, Map.Entry::getValue))),
                        new GenericArray(new BinaryString[] {fromString("v1"), fromString("v5")}),
                        new GenericArray(new Integer[] {10, 30}),
                        true,
                        (byte) 22,
                        (short) 356,
                        23567222L,
                        "varbinary_v".getBytes(StandardCharsets.UTF_8),
                        Timestamp.fromLocalDateTime(LocalDateTime.parse("2007-12-03T10:15:30")),
                        Timestamp.fromLocalDateTime(LocalDateTime.parse("2007-12-03T10:15:30")),
                        DateTimeUtils.toInternal(LocalDate.parse("2022-05-02")),
                        Decimal.fromBigDecimal(BigDecimal.valueOf(0.21), 2, 2),
                        Decimal.fromBigDecimal(BigDecimal.valueOf(65782123123.01), 38, 2),
                        Decimal.fromBigDecimal(BigDecimal.valueOf(62123123.5), 10, 1));

        // CatalystTypeConverters does not support char and varchar, we need to replace char and
        // varchar with string
        Function1<Object, Object> sparkConverter =
                CatalystTypeConverters.createToScalaConverter(
                        CharVarcharUtils.replaceCharVarcharWithString(
                                SparkTypeUtils.fromPaimonType(ALL_TYPES)));
        org.apache.spark.sql.Row sparkRow =
                (org.apache.spark.sql.Row)
                        sparkConverter.apply(SparkInternalRow.create(ALL_TYPES).replace(rowData));

        String expected =
                "1,"
                        + "jingsong,"
                        + "apache,"
                        + "paimon,"
                        + "22.2,"
                        + "Map(key2 -> [2.4,3.5], key1 -> [1.2,2.3]),"
                        + "[v1, v5],"
                        + "[10, 30],"
                        + "true,"
                        + "22,"
                        + "356,"
                        + "23567222,"
                        + "[B@,"
                        + "2007-12-03 18:15:30.0,"
                        + "2007-12-03T10:15:30,"
                        + "2022-05-02,"
                        + "0.21,"
                        + "65782123123.01,"
                        + "62123123.5";
        assertThat(sparkRowToString(sparkRow)).isEqualTo(expected);

        SparkRow sparkRowData = new SparkRow(ALL_TYPES, sparkRow);
        sparkRow =
                (org.apache.spark.sql.Row)
                        sparkConverter.apply(
                                SparkInternalRow.create(ALL_TYPES).replace(sparkRowData));
        assertThat(sparkRowToString(sparkRow)).isEqualTo(expected);
        TimeZone.setDefault(tz);
    }

    @Test
    public void testReadBlobWithProvidedUriReaderFactory() throws Exception {
        byte[] bytes = new byte[] {1, 2, 3};
        java.nio.file.Path blobFile = tempPath.resolve("blob");
        Files.write(blobFile, bytes);
        byte[] descriptor =
                new BlobDescriptor(blobFile.toUri().toString(), 0, bytes.length).serialize();
        StructType schema =
                new StructType().add("blob", org.apache.spark.sql.types.DataTypes.BinaryType);

        SparkInternalRowWrapper wrapper =
                SparkInternalRowWrapper.fromUriReaderFactory(
                                schema,
                                1,
                                schema,
                                UriReaderFactory.fromFileIO(LocalFileIO.create()))
                        .replace(new GenericInternalRow(new Object[] {descriptor}));

        assertThat(wrapper.getBlob(0).toData()).isEqualTo(bytes);
    }

    @Test
    public void testBlobDescriptorResolvingRowReattachesReader() throws Exception {
        byte[] bytes = new byte[] {1, 2, 3};
        java.nio.file.Path blobFile = tempPath.resolve("resolved-blob");
        Files.write(blobFile, bytes);
        BlobDescriptor descriptor =
                new BlobDescriptor(blobFile.toUri().toString(), 0, bytes.length);
        UriReader failingReader =
                new UriReader() {
                    @Override
                    public SeekableInputStream newInputStream(String uri) throws IOException {
                        throw new IOException("Should use reattached reader.");
                    }
                };

        InternalRow row = GenericRow.of(Blob.fromDescriptor(failingReader, descriptor));
        BlobDescriptorResolvingRow resolvingRow =
                new BlobDescriptorResolvingRow(
                        row, UriReaderFactory.fromFileIO(LocalFileIO.create()));

        assertThatThrownBy(() -> row.getBlob(0).toData())
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Should use reattached reader.");
        assertThat(resolvingRow.getBlob(0).toData()).isEqualTo(bytes);
    }

    @Test
    public void testBlobDescriptorResolvingRowScopesReattachedReader() {
        byte[] descriptorBytes = new byte[] {1, 2, 3};
        byte[] managedBytes = new byte[] {4, 5, 6};
        BlobDescriptor descriptor = new BlobDescriptor("scoped://descriptor", 0, -1);
        BlobDescriptor managedDescriptor = new BlobDescriptor("scoped://managed", 0, -1);
        InternalRow row =
                GenericRow.of(
                        Blob.fromDescriptor(new ByteArrayUriReader(descriptorBytes), descriptor),
                        Blob.fromDescriptor(
                                new ByteArrayUriReader(managedBytes), managedDescriptor));
        UriReaderFactory failingReaderFactory =
                new UriReaderFactory(null) {
                    @Override
                    protected UriReader newReader(URI uri) {
                        return new UriReader() {
                            @Override
                            public SeekableInputStream newInputStream(String uri)
                                    throws IOException {
                                throw new IOException("Should not reattach managed reader.");
                            }
                        };
                    }
                };

        BlobDescriptorResolvingRow resolvingRow =
                new BlobDescriptorResolvingRow(row, failingReaderFactory, new int[] {0});

        assertThatThrownBy(() -> resolvingRow.getBlob(0).toData())
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Should not reattach managed reader.");
        assertThat(resolvingRow.getBlob(1).toData()).isEqualTo(managedBytes);
    }

    private static class ByteArrayUriReader implements UriReader {

        private final byte[] bytes;

        private ByteArrayUriReader(byte[] bytes) {
            this.bytes = bytes;
        }

        @Override
        public SeekableInputStream newInputStream(String uri) {
            return SeekableInputStream.wrap(new ByteArrayInputStream(bytes));
        }
    }

    @Test
    public void testMapBlobRejectsNullKey() {
        Map<Object, Object> blobMap = new LinkedHashMap<>();
        blobMap.put(null, Blob.fromData(new byte[] {1}));

        assertThatThrownBy(
                        () ->
                                DataConverter.fromPaimon(
                                        new GenericMap(blobMap),
                                        DataTypes.MAP(DataTypes.STRING(), DataTypes.BLOB()),
                                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Spark MAP<X, BLOB> does not support null keys.");

        Map<Object, Object> intMap = new LinkedHashMap<>();
        intMap.put(null, 1);

        assertThatThrownBy(
                        () ->
                                DataConverter.fromPaimon(
                                        new GenericMap(intMap),
                                        DataTypes.MAP(DataTypes.INT(), DataTypes.INT()),
                                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Spark map data does not support null keys.");
    }

    @Test
    public void testGetTimestampNtz() {
        Timestamp timestamp =
                Timestamp.fromLocalDateTime(LocalDateTime.parse("2026-08-31T10:15:30.123456"));
        RowType rowType = RowType.of(DataTypes.TIMESTAMP());
        SparkInternalRow row = SparkInternalRow.create(rowType).replace(GenericRow.of(timestamp));

        assertThat(row.get(0, SparkTypeUtils.fromPaimonType(DataTypes.TIMESTAMP())))
                .isEqualTo(timestamp.toMicros());
    }

    private String sparkRowToString(org.apache.spark.sql.Row row) {
        return JavaConverters.seqAsJavaList(row.toSeq()).stream()
                .map(
                        x ->
                                (x instanceof scala.collection.Seq)
                                        ? JavaConverters.seqAsJavaList(
                                                (scala.collection.Seq<Object>) x)
                                        : x)
                .map(Object::toString)
                // Since the toString result of Spark's binary col is unstable, replace it
                .map(x -> x.startsWith("[B@") ? "[B@" : x)
                .collect(Collectors.joining(","));
    }
}
