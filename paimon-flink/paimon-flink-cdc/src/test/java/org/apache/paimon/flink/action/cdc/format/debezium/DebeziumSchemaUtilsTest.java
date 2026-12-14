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

package org.apache.paimon.flink.action.cdc.format.debezium;

import org.apache.paimon.flink.action.cdc.TypeMapping;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;

import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Test class for DebeziumSchemaUtils. */
public class DebeziumSchemaUtilsTest {
    @Test
    public void testFromDebeziumAvroTypeWithGenericUnion() {
        // Create a union schema with multiple non-null types
        Schema stringSchema = Schema.create(Schema.Type.STRING);
        Schema intSchema = Schema.create(Schema.Type.INT);
        Schema unionSchema = Schema.createUnion(Arrays.asList(stringSchema, intSchema));

        // Test that an exception is thrown for generic unions
        UnsupportedOperationException exception =
                Assertions.assertThrows(
                        UnsupportedOperationException.class,
                        () -> DebeziumSchemaUtils.avroToPaimonDataType(unionSchema));

        Assertions.assertEquals("Generic unions are not supported", exception.getMessage());
    }

    @Test
    public void testFromDebeziumAvroTypeWithLogicalTypes() {
        // Test date logical type
        Schema dateSchema = Schema.create(Schema.Type.INT);
        LogicalTypes.date().addToSchema(dateSchema);
        DataType dateType = DebeziumSchemaUtils.avroToPaimonDataType(dateSchema);
        Assertions.assertEquals(DataTypes.DATE(), dateType);

        // Test decimal logical type
        Schema decimalSchema = Schema.create(Schema.Type.BYTES);
        LogicalTypes.decimal(10, 2).addToSchema(decimalSchema);
        DataType decimalType = DebeziumSchemaUtils.avroToPaimonDataType(decimalSchema);
        Assertions.assertEquals(DataTypes.DECIMAL(10, 2), decimalType);

        // Test timestamp-millis logical type
        Schema timestampMillisSchema = Schema.create(Schema.Type.LONG);
        LogicalTypes.timestampMillis().addToSchema(timestampMillisSchema);
        DataType timestampMillisType =
                DebeziumSchemaUtils.avroToPaimonDataType(timestampMillisSchema);
        Assertions.assertEquals(DataTypes.TIMESTAMP_MILLIS(), timestampMillisType);

        // Test timestamp-micros logical type
        Schema timestampMicrosSchema = Schema.create(Schema.Type.LONG);
        LogicalTypes.timestampMicros().addToSchema(timestampMicrosSchema);
        DataType timestampMicrosType =
                DebeziumSchemaUtils.avroToPaimonDataType(timestampMicrosSchema);
        Assertions.assertEquals(DataTypes.TIMESTAMP(), timestampMicrosType);
    }

    @Test
    public void testFromDebeziumAvroTypeWithPrimitiveTypes() {
        // Test boolean type
        Schema booleanSchema = Schema.create(Schema.Type.BOOLEAN);
        DataType booleanType = DebeziumSchemaUtils.avroToPaimonDataType(booleanSchema);
        Assertions.assertEquals(DataTypes.BOOLEAN(), booleanType);

        // Test int type
        Schema intSchema = Schema.create(Schema.Type.INT);
        DataType intType = DebeziumSchemaUtils.avroToPaimonDataType(intSchema);
        Assertions.assertEquals(DataTypes.INT(), intType);

        // Test long type
        Schema longSchema = Schema.create(Schema.Type.LONG);
        DataType longType = DebeziumSchemaUtils.avroToPaimonDataType(longSchema);
        Assertions.assertEquals(DataTypes.BIGINT(), longType);

        // Test float type
        Schema floatSchema = Schema.create(Schema.Type.FLOAT);
        DataType floatType = DebeziumSchemaUtils.avroToPaimonDataType(floatSchema);
        Assertions.assertEquals(DataTypes.FLOAT(), floatType);

        // Test double type
        Schema doubleSchema = Schema.create(Schema.Type.DOUBLE);
        DataType doubleType = DebeziumSchemaUtils.avroToPaimonDataType(doubleSchema);
        Assertions.assertEquals(DataTypes.DOUBLE(), doubleType);

        // Test enum type
        Schema enumSchema =
                Schema.createEnum("TestEnum", null, null, Arrays.asList("VALUE1", "VALUE2"));
        DataType enumType = DebeziumSchemaUtils.avroToPaimonDataType(enumSchema);
        Assertions.assertEquals(DataTypes.STRING(), enumType);

        // Test string type
        Schema stringSchema = Schema.create(Schema.Type.STRING);
        DataType stringType = DebeziumSchemaUtils.avroToPaimonDataType(stringSchema);
        Assertions.assertEquals(DataTypes.STRING(), stringType);

        // Test bytes type
        Schema bytesSchema = Schema.create(Schema.Type.BYTES);
        DataType bytesType = DebeziumSchemaUtils.avroToPaimonDataType(bytesSchema);
        Assertions.assertEquals(DataTypes.BYTES(), bytesType);
    }

    @Test
    public void testFromDebeziumAvroTypeWithComplexTypes() {
        // Test array type
        Schema stringSchema = Schema.create(Schema.Type.STRING);
        Schema arraySchema = Schema.createArray(stringSchema);
        DataType arrayType = DebeziumSchemaUtils.avroToPaimonDataType(arraySchema);
        Assertions.assertEquals(DataTypes.ARRAY(DataTypes.STRING()), arrayType);

        // Test map type
        Schema mapSchema = Schema.createMap(stringSchema);
        DataType mapType = DebeziumSchemaUtils.avroToPaimonDataType(mapSchema);
        Assertions.assertEquals(DataTypes.MAP(DataTypes.STRING(), DataTypes.STRING()), mapType);

        // Test record type
        Schema recordSchema = Schema.createRecord("TestRecord", null, null, false);
        List<Schema.Field> fields =
                Arrays.asList(
                        new Schema.Field("field1", stringSchema, null, null),
                        new Schema.Field("field2", Schema.create(Schema.Type.INT), null, null));
        recordSchema.setFields(fields);
        DataType recordType = DebeziumSchemaUtils.avroToPaimonDataType(recordSchema);

        DataField[] expectedFields =
                new DataField[] {
                    DataTypes.FIELD(0, "field1", DataTypes.STRING(), null),
                    DataTypes.FIELD(1, "field2", DataTypes.INT(), null)
                };
        Assertions.assertEquals(DataTypes.ROW(expectedFields), recordType);
    }

    @Test
    public void testAvroToPaimonDataTypeWithTypeMapping() {
        // TINYINT(1) as described by debezium with "column.propagate.source.type"
        Schema tinyint1Schema = Schema.create(Schema.Type.INT);
        Map<String, String> connectParameters = new HashMap<>();
        connectParameters.put("__debezium.source.column.type", "TINYINT");
        connectParameters.put("__debezium.source.column.length", "1");
        tinyint1Schema.addProp("connect.parameters", connectParameters);

        Assertions.assertEquals(
                DataTypes.BOOLEAN(), DebeziumSchemaUtils.avroToPaimonDataType(tinyint1Schema));
        Assertions.assertEquals(
                DataTypes.TINYINT(),
                DebeziumSchemaUtils.avroToPaimonDataType(
                        tinyint1Schema,
                        TypeMapping.parse(
                                new String[] {
                                    TypeMapping.TypeMappingMode.TINYINT1_NOT_BOOL.configString()
                                })));
    }

    @Test
    public void testAvroToPaimonDataTypeAllDateToString() {
        TypeMapping typeMapping = TypeMapping.parse(new String[] {"all-date-to-string"});

        // DATE column described by debezium with "column.propagate.source.type"
        Schema dateSchema = Schema.create(Schema.Type.INT);
        Map<String, String> dateParameters = new HashMap<>();
        dateParameters.put("__debezium.source.column.type", "DATE");
        dateSchema.addProp("connect.parameters", dateParameters);

        // TIMESTAMP(6) column described by debezium with "column.propagate.source.type"
        Schema timestampSchema = Schema.create(Schema.Type.LONG);
        Map<String, String> timestampParameters = new HashMap<>();
        timestampParameters.put("__debezium.source.column.type", "TIMESTAMP");
        timestampParameters.put("__debezium.source.column.length", "26");
        timestampParameters.put("__debezium.source.column.scale", "6");
        timestampSchema.addProp("connect.parameters", timestampParameters);

        Assertions.assertEquals(
                DataTypes.DATE(), DebeziumSchemaUtils.avroToPaimonDataType(dateSchema));
        Assertions.assertEquals(
                DataTypes.STRING(),
                DebeziumSchemaUtils.avroToPaimonDataType(dateSchema, typeMapping));

        Assertions.assertEquals(
                DataTypes.TIMESTAMP(6), DebeziumSchemaUtils.avroToPaimonDataType(timestampSchema));
        Assertions.assertEquals(
                DataTypes.STRING(),
                DebeziumSchemaUtils.avroToPaimonDataType(timestampSchema, typeMapping));
    }

    @Test
    public void testAvroLogicalTypesAllDateToString() {
        TypeMapping typeMapping = TypeMapping.parse(new String[] {"all-date-to-string"});

        // schemas without "column.propagate.source.type", mapped by avro logical types
        Schema dateSchema = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
        Schema timestampMillisSchema =
                LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
        Schema timestampMicrosSchema =
                LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG));
        Schema nullableTimestampSchema =
                Schema.createUnion(
                        Schema.create(Schema.Type.NULL),
                        LogicalTypes.timestampMillis()
                                .addToSchema(Schema.create(Schema.Type.LONG)));

        Assertions.assertEquals(
                DataTypes.DATE(), DebeziumSchemaUtils.avroToPaimonDataType(dateSchema));
        Assertions.assertEquals(
                DataTypes.TIMESTAMP_MILLIS(),
                DebeziumSchemaUtils.avroToPaimonDataType(timestampMillisSchema));
        Assertions.assertEquals(
                DataTypes.TIMESTAMP(),
                DebeziumSchemaUtils.avroToPaimonDataType(timestampMicrosSchema));
        Assertions.assertEquals(
                DataTypes.TIMESTAMP_MILLIS().copy(true),
                DebeziumSchemaUtils.avroToPaimonDataType(nullableTimestampSchema));

        Assertions.assertEquals(
                DataTypes.STRING(),
                DebeziumSchemaUtils.avroToPaimonDataType(dateSchema, typeMapping));
        Assertions.assertEquals(
                DataTypes.STRING(),
                DebeziumSchemaUtils.avroToPaimonDataType(timestampMillisSchema, typeMapping));
        Assertions.assertEquals(
                DataTypes.STRING(),
                DebeziumSchemaUtils.avroToPaimonDataType(timestampMicrosSchema, typeMapping));
        Assertions.assertEquals(
                DataTypes.STRING().copy(true),
                DebeziumSchemaUtils.avroToPaimonDataType(nullableTimestampSchema, typeMapping));
    }

    @Test
    public void testTransformAvroRawValueByLogicalType() {
        TypeMapping typeMapping = TypeMapping.parse(new String[] {"all-date-to-string"});

        // values of schemas which do not carry the debezium connect name
        Assertions.assertEquals(
                "2023-01-01",
                DebeziumSchemaUtils.transformAvroRawValue(
                        "19358",
                        LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT)),
                        typeMapping,
                        null,
                        ZoneOffset.UTC));
        Assertions.assertEquals(
                "2023-01-01 00:00:00.000",
                DebeziumSchemaUtils.transformAvroRawValue(
                        "1672531200000",
                        LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG)),
                        typeMapping,
                        null,
                        ZoneOffset.UTC));
        Assertions.assertEquals(
                "2023-01-01 00:00:00.123456",
                DebeziumSchemaUtils.transformAvroRawValue(
                        "1672531200123456",
                        LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG)),
                        typeMapping,
                        null,
                        ZoneOffset.UTC));
    }
}
