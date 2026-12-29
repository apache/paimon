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

package org.apache.paimon.flink.action.cdc;

import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link ComputedColumnResolver}. */
class ComputedColumnResolverTest {

    @Test
    void testResolvesComputedColumnsAgainstRecordFields() {
        ComputedColumnResolver resolver =
                new ComputedColumnResolver(
                        Arrays.asList(
                                "yr=substring(dt,0,4)", "dt=date_format(create_time,yyyy-MM-dd)"),
                        new CdcMetadataConverter[0],
                        true);

        List<ComputedColumn> columns =
                resolver.resolve(
                        null,
                        "orders",
                        fields(new DataField(0, "create_time", DataTypes.STRING())));

        assertThat(columns).extracting(ComputedColumn::columnName).containsExactly("dt", "yr");
        Map<String, String> row = new HashMap<>();
        row.put("create_time", "2024-12-30 10:00:00.000");
        for (ComputedColumn column : columns) {
            row.put(column.columnName(), column.evalFromRecord(row));
        }
        assertThat(row).containsEntry("dt", "2024-12-30").containsEntry("yr", "2024");
    }

    @Test
    void testCachedColumnsAreReusedUntilFieldsChange() {
        ComputedColumnResolver resolver =
                new ComputedColumnResolver(
                        Collections.singletonList("prefix=truncate(num,2)"),
                        new CdcMetadataConverter[0],
                        true);
        List<DataField> stringFields = fields(new DataField(0, "num", DataTypes.STRING()));

        List<ComputedColumn> columns = resolver.resolve(null, "orders", stringFields);
        assertThat(resolver.resolve(null, "orders", stringFields)).isSameAs(columns);
        assertThat(columns.get(0).columnType()).isEqualTo(DataTypes.STRING());

        // A schema evolution changes the type the expression is built from.
        List<ComputedColumn> evolved =
                resolver.resolve(null, "orders", fields(new DataField(0, "num", DataTypes.INT())));
        assertThat(evolved).isNotSameAs(columns);
        assertThat(evolved.get(0).columnType()).isEqualTo(DataTypes.INT());
        assertThat(evolved.get(0).eval("12345")).isEqualTo("12344");
    }

    @Test
    void testMissingReferencedFieldIsReportedWithTableAndAvailableFields() {
        ComputedColumnResolver resolver =
                new ComputedColumnResolver(
                        Collections.singletonList("dt=date_format(create_time,yyyy-MM-dd)"),
                        new CdcMetadataConverter[0],
                        true);

        assertThatThrownBy(
                        () ->
                                resolver.resolve(
                                        null,
                                        "orders",
                                        fields(new DataField(0, "id", DataTypes.INT()))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Computed column 'dt'")
                .hasMessageContaining("table 'orders'")
                .hasMessageContaining("create_time")
                .hasMessageContaining("id");
    }

    @Test
    void testLaterRecordWithoutReferencedFieldEvaluatesToNull() {
        ComputedColumnResolver resolver =
                new ComputedColumnResolver(
                        Collections.singletonList("dt=date_format(create_time,yyyy-MM-dd)"),
                        new CdcMetadataConverter[0],
                        true);
        List<ComputedColumn> columns =
                resolver.resolve(
                        null,
                        "orders",
                        fields(new DataField(0, "create_time", DataTypes.STRING())));

        // A record which omits the referenced field keeps the types resolved earlier.
        List<ComputedColumn> later =
                resolver.resolve(null, "orders", fields(new DataField(0, "id", DataTypes.INT())));
        assertThat(later.get(0).columnType()).isEqualTo(DataTypes.STRING());
        assertThat(later.get(0).evalFromRecord(Collections.singletonMap("id", "1"))).isNull();
    }

    @Test
    void testTypesPresentInRecordAreUsedForTheWholeChain() {
        ComputedColumnResolver resolver =
                new ComputedColumnResolver(
                        Arrays.asList(
                                "prefix=truncate(num,2)", "dt=date_format(create_time,yyyy-MM-dd)"),
                        new CdcMetadataConverter[0],
                        true);
        resolver.resolve(
                null,
                "orders",
                fields(
                        new DataField(0, "num", DataTypes.STRING()),
                        new DataField(1, "create_time", DataTypes.STRING())));

        // The record changes the type of num and omits create_time.
        List<ComputedColumn> columns =
                resolver.resolve(null, "orders", fields(new DataField(0, "num", DataTypes.INT())));

        Map<String, String> row = new HashMap<>();
        row.put("num", "12345");
        for (ComputedColumn column : columns) {
            row.put(column.columnName(), column.evalFromRecord(row));
        }
        // The chain is re-resolved with the type present in this record.
        assertThat(row).containsEntry("prefix", "12344").containsEntry("dt", null);
    }

    @Test
    void testSparseRecordResolvesAfterRestore() {
        ComputedColumnResolver resolver =
                new ComputedColumnResolver(
                        Collections.singletonList("dt=date_format(create_time,yyyy-MM-dd)"),
                        new CdcMetadataConverter[0],
                        true);
        resolver.resolve(
                null, "orders", fields(new DataField(0, "create_time", DataTypes.STRING())));

        // A parser which continues after a restart or on another subtask restores these fields.
        ComputedColumnResolver restored =
                new ComputedColumnResolver(
                        Collections.singletonList("dt=date_format(create_time,yyyy-MM-dd)"),
                        new CdcMetadataConverter[0],
                        true);
        restored.restore(resolver.snapshot());

        List<ComputedColumn> columns =
                restored.resolve(null, "orders", fields(new DataField(0, "id", DataTypes.INT())));
        assertThat(columns.get(0).columnType()).isEqualTo(DataTypes.STRING());
        assertThat(columns.get(0).evalFromRecord(Collections.singletonMap("id", "1"))).isNull();
    }

    @Test
    void testResolverWorksAfterSerialization() throws Exception {
        ComputedColumnResolver resolver =
                new ComputedColumnResolver(
                        Collections.singletonList("dt=date_format(create_time,yyyy-MM-dd)"),
                        new CdcMetadataConverter[0],
                        true);
        resolver.resolve(
                null, "orders", fields(new DataField(0, "create_time", DataTypes.STRING())));

        ComputedColumnResolver copy = roundTrip(resolver);
        List<ComputedColumn> columns =
                copy.resolve(
                        null,
                        "orders",
                        fields(new DataField(0, "create_time", DataTypes.STRING())));

        assertThat(columns.get(0).eval("2024-12-30 10:00:00.000")).isEqualTo("2024-12-30");
    }

    @Test
    void testTableDiscardedByTheActionIsNotResolved() {
        ComputedColumnResolver resolver =
                new ComputedColumnResolver(
                        Collections.singletonList("dt=date_format(create_time,yyyy-MM-dd)"),
                        new CdcMetadataConverter[0],
                        true,
                        new ComputedColumnResolver.SourceTableFilter(".*", null, "orders", null));

        // A record of a table which is not synchronized must not fail the job.
        assertThat(
                        resolver.resolve(
                                "shop",
                                "customers",
                                fields(new DataField(0, "id", DataTypes.INT()))))
                .isEmpty();

        assertThatThrownBy(
                        () ->
                                resolver.resolve(
                                        "shop",
                                        "orders",
                                        fields(new DataField(0, "id", DataTypes.INT()))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Computed column 'dt'")
                .hasMessageContaining("table 'shop.orders'");
    }

    @Test
    void testSameTableNameOfDifferentDatabasesIsResolvedIndependently() {
        ComputedColumnResolver resolver =
                new ComputedColumnResolver(
                        Collections.singletonList("dt=date_format(create_time,yyyy-MM-dd)"),
                        new CdcMetadataConverter[0],
                        true);
        List<DataField> fieldsWithReference =
                fields(new DataField(0, "create_time", DataTypes.STRING()));

        assertThat(
                        resolver.resolve("shop_a", "orders", fieldsWithReference)
                                .get(0)
                                .eval("2024-12-30 10:00:00.000"))
                .isEqualTo("2024-12-30");

        // The fields of another database's table with the same name must not reuse the cache.
        assertThatThrownBy(
                        () ->
                                resolver.resolve(
                                        "shop_b",
                                        "orders",
                                        fields(new DataField(0, "id", DataTypes.INT()))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("table 'shop_b.orders'");
    }

    @Test
    void testKnownFieldIsRetainedAfterRestore() {
        ComputedColumnResolver resolver =
                new ComputedColumnResolver(
                        Collections.singletonList("dt=substring(a1,0,3)"),
                        new CdcMetadataConverter[0],
                        false);
        resolver.resolve(
                null,
                "orders",
                fields(
                        new DataField(0, "a1", DataTypes.STRING()),
                        new DataField(1, "dt", DataTypes.BIGINT())));

        ComputedColumnResolver restored =
                new ComputedColumnResolver(
                        Collections.singletonList("dt=substring(a1,0,3)"),
                        new CdcMetadataConverter[0],
                        false);
        restored.restore(resolver.snapshot());

        // The type of a field which a sparse record omits is known, also after a restore.
        assertThat(restored.knownField(null, "orders", "DT").type()).isEqualTo(DataTypes.BIGINT());
        assertThat(restored.knownField(null, "customers", "dt")).isNull();
    }

    private static List<DataField> fields(DataField... fields) {
        return Arrays.asList(fields);
    }

    private static ComputedColumnResolver roundTrip(ComputedColumnResolver resolver)
            throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
            output.writeObject(resolver);
        }
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return (ComputedColumnResolver) input.readObject();
        }
    }
}
