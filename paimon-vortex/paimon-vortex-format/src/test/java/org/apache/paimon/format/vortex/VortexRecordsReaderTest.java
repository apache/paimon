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

import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests for Vortex records reader schema handling. */
public class VortexRecordsReaderTest {

    @Test
    public void testPhysicalReadRowTypePrunesDataColumnsWithVirtualRowTracking() {
        RowType dataSchemaRowType =
                RowType.builder()
                        .field("f_int", DataTypes.INT())
                        .field("f_string", DataTypes.STRING())
                        .field("f_double", DataTypes.DOUBLE())
                        .build();
        RowType projectedRowType =
                SpecialFields.rowTypeWithRowId(dataSchemaRowType)
                        .project(Arrays.asList("f_string", SpecialFields.ROW_ID.name()));

        RowType physicalReadRowType =
                VortexRecordsReader.physicalReadRowType(dataSchemaRowType, projectedRowType);
        int[] physicalFieldMapping =
                VortexRecordsReader.physicalFieldMapping(
                        dataSchemaRowType, physicalReadRowType, projectedRowType);

        assertEquals(1, physicalReadRowType.getFieldCount());
        assertEquals("f_string", physicalReadRowType.getFields().get(0).name());
        assertArrayEquals(new int[] {0, -1}, physicalFieldMapping);
    }

    @Test
    public void testPhysicalSequenceColumnIsReadNotSynthesized() {
        // The primary-key file format stores _SEQUENCE_NUMBER as a physical column; it must map
        // to its physical index, not be reserved for row-tracking synthesis.
        RowType dataSchemaRowType =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()),
                        SpecialFields.SEQUENCE_NUMBER,
                        SpecialFields.VALUE_KIND,
                        new DataField(1, "v", DataTypes.BIGINT()));
        RowType projectedRowType = dataSchemaRowType;

        RowType physicalReadRowType =
                VortexRecordsReader.physicalReadRowType(dataSchemaRowType, projectedRowType);
        int[] physicalFieldMapping =
                VortexRecordsReader.physicalFieldMapping(
                        dataSchemaRowType, physicalReadRowType, projectedRowType);

        assertEquals(dataSchemaRowType, physicalReadRowType);
        assertEquals(null, physicalFieldMapping);
    }

    @Test
    public void testPhysicalFieldMappingPrefersFieldIdOverName() {
        RowType dataSchemaRowType =
                RowType.of(
                        new DataField(1, "old_name", DataTypes.STRING()),
                        new DataField(2, "new_name", DataTypes.INT()));
        RowType projectedRowType =
                RowType.of(new DataField(1, "new_name", DataTypes.STRING()), SpecialFields.ROW_ID);

        RowType physicalReadRowType =
                VortexRecordsReader.physicalReadRowType(dataSchemaRowType, projectedRowType);
        int[] physicalFieldMapping =
                VortexRecordsReader.physicalFieldMapping(
                        dataSchemaRowType, physicalReadRowType, projectedRowType);

        assertEquals(1, physicalReadRowType.getFieldCount());
        assertEquals("old_name", physicalReadRowType.getFields().get(0).name());
        assertArrayEquals(new int[] {0, -1}, physicalFieldMapping);
    }

    @Test
    public void testPhysicalReadRowTypeUsesFileFieldNamesAndPreservesNestedProjection() {
        DataField a = new DataField(1, "a", DataTypes.INT());
        DataField b = new DataField(2, "b", DataTypes.INT());
        DataField itemK = new DataField(4, "k", DataTypes.STRING());
        DataField itemV = new DataField(5, "v", DataTypes.INT());
        RowType tableDataSchema =
                SpecialFields.rowTypeWithRowTracking(
                        RowType.of(
                                new DataField(0, "payload", RowType.of(a, b)),
                                new DataField(
                                        3, "items", DataTypes.ARRAY(RowType.of(itemK, itemV)))),
                        true,
                        true);
        RowType projectedRowType =
                RowType.of(
                        new DataField(0, "payload", RowType.of(b)),
                        new DataField(3, "items", DataTypes.ARRAY(RowType.of(itemV))),
                        SpecialFields.ROW_ID,
                        SpecialFields.SEQUENCE_NUMBER);

        // Uncompacted file omits physical _ROW_ID and _SEQUENCE_NUMBER even though tableDataSchema
        // declares them.
        Set<String> uncompactedFileFields = new HashSet<>(Arrays.asList("payload", "items"));
        RowType physicalReadRowType =
                VortexRecordsReader.physicalReadRowType(
                        tableDataSchema, projectedRowType, uncompactedFileFields);
        int[] physicalFieldMapping =
                VortexRecordsReader.physicalFieldMapping(
                        tableDataSchema,
                        physicalReadRowType,
                        projectedRowType,
                        uncompactedFileFields);

        assertEquals(
                RowType.of(
                        new DataField(0, "payload", RowType.of(b)),
                        new DataField(3, "items", DataTypes.ARRAY(RowType.of(itemV)))),
                physicalReadRowType);
        assertArrayEquals(new int[] {0, 1, -1, -1}, physicalFieldMapping);

        // Compacted file stores _ROW_ID and _SEQUENCE_NUMBER physically.
        Set<String> compactedFileFields =
                new HashSet<>(
                        Arrays.asList(
                                "payload",
                                "items",
                                SpecialFields.ROW_ID.name(),
                                SpecialFields.SEQUENCE_NUMBER.name()));
        assertEquals(
                projectedRowType,
                VortexRecordsReader.physicalReadRowType(
                        tableDataSchema, projectedRowType, compactedFileFields));
        assertNull(
                VortexRecordsReader.physicalFieldMapping(
                        tableDataSchema, projectedRowType, projectedRowType, compactedFileFields));
    }

    @Test
    public void testNeedsPhysicalFieldCheck() {
        RowType appendDataSchema =
                SpecialFields.rowTypeWithRowTracking(
                        RowType.of(new DataField(0, "id", DataTypes.INT())), true, true);
        assertFalse(
                VortexRecordsReader.needsPhysicalFieldCheck(
                        appendDataSchema, RowType.of(new DataField(0, "id", DataTypes.INT()))));
        assertTrue(
                VortexRecordsReader.needsPhysicalFieldCheck(
                        appendDataSchema,
                        RowType.of(new DataField(0, "id", DataTypes.INT()), SpecialFields.ROW_ID)));
        assertTrue(
                VortexRecordsReader.needsPhysicalFieldCheck(
                        appendDataSchema, RowType.of(SpecialFields.SEQUENCE_NUMBER)));

        RowType pkDataSchema =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()),
                        SpecialFields.SEQUENCE_NUMBER,
                        SpecialFields.VALUE_KIND,
                        new DataField(1, "v", DataTypes.BIGINT()));
        assertFalse(
                VortexRecordsReader.needsPhysicalFieldCheck(
                        pkDataSchema,
                        pkDataSchema.project(
                                Collections.singletonList(SpecialFields.SEQUENCE_NUMBER.name()))));
    }
}
