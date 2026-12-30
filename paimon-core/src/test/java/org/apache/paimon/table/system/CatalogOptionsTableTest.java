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

package org.apache.paimon.table.system;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.CatalogTableType;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.ReadBuilder;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.catalog.Catalog.SYSTEM_DATABASE_NAME;
import static org.apache.paimon.table.system.CatalogOptionsTable.CATALOG_OPTIONS;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link CatalogOptionsTable}. */
public class CatalogOptionsTableTest extends TableTestBase {

    private Catalog catalog;

    private CatalogOptionsTable catalogOptionsTable;
    private Options catalogOptions;
    @TempDir java.nio.file.Path tempDir;

    @BeforeEach
    public void before() throws Exception {
        catalogOptions = new Options();
        catalogOptions.set(CatalogOptions.TABLE_TYPE, CatalogTableType.MANAGED);
        catalogOptions.set(CatalogOptions.CATALOG_OPTIONS_TABLE_ENABLED, true);
        catalogOptions.set("table-default.scan.infer-parallelism", "false");
        catalogOptions.set(CatalogOptions.WAREHOUSE, tempDir.toUri().toString());
        catalog = CatalogFactory.createCatalog(CatalogContext.create(catalogOptions));
        catalogOptionsTable =
                (CatalogOptionsTable)
                        catalog.getTable(new Identifier(SYSTEM_DATABASE_NAME, CATALOG_OPTIONS));
    }

    @Test
    public void testCatalogOptionsTable() throws Exception {
        List<InternalRow> expectRow = getExpectedResult();
        List<InternalRow> result = read(catalogOptionsTable);
        assertThat(result).containsExactlyElementsOf(expectRow);
    }

    @Test
    public void testExecuteFilterBeforeProjection() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(CatalogOptionsTable.TABLE_TYPE);
        int key = builder.indexOf("key");
        int value = builder.indexOf("value");
        BinaryString enabledKey =
                BinaryString.fromString(CatalogOptions.CATALOG_OPTIONS_TABLE_ENABLED.key());
        Predicate filter = builder.equal(key, enabledKey);
        Predicate missing = builder.contains(key, BinaryString.fromString("ZZZ_MISSING"));

        assertThat(readWithFilter(filter, value))
                .containsExactly(GenericRow.of(BinaryString.fromString("true")));
        assertThat(readWithFilter(missing, value)).isEmpty();
    }

    private List<InternalRow> getExpectedResult() {
        List<InternalRow> expectedRow = new ArrayList<>();
        for (Map.Entry<String, String> option : catalogOptions.toMap().entrySet()) {
            expectedRow.add(
                    GenericRow.of(
                            BinaryString.fromString(option.getKey()),
                            BinaryString.fromString(option.getValue())));
        }
        return expectedRow;
    }

    private List<InternalRow> readWithFilter(Predicate filter, int... projection) throws Exception {
        ReadBuilder readBuilder =
                catalogOptionsTable.newReadBuilder().withFilter(filter).withProjection(projection);
        RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(readBuilder.newScan().plan());
        InternalRowSerializer serializer = new InternalRowSerializer(readBuilder.readType());
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
        return rows;
    }
}
