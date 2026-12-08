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

package org.apache.paimon.flink.sink.cdc;

import org.apache.paimon.flink.action.cdc.CdcMetadataConverter;
import org.apache.paimon.flink.action.cdc.ComputedColumn;
import org.apache.paimon.flink.action.cdc.ComputedColumnUtils;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.DataField;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.flink.action.cdc.CdcActionCommonUtils.buildPaimonSchema;
import static org.apache.paimon.utils.StringUtils.toLowerCaseIfNeed;

/** Build schema for new table found in database synchronization. */
public class NewTableSchemaBuilder implements Serializable {

    private final Map<String, String> tableConfig;
    private final Map<String, Map<String, String>> tableConfigByTable;
    private final boolean caseSensitive;
    private final List<String> partitionKeys;
    private final List<String> primaryKeys;
    private final List<ComputedColumn> computedColumns;
    private final boolean requirePrimaryKeys;
    private final boolean syncPKeysFromSourceSchema;
    private final CdcMetadataConverter[] metadataConverters;
    private final Map<String, List<String>> partitionKeyMultiple;

    public NewTableSchemaBuilder(
            Map<String, String> tableConfig,
            Map<String, Map<String, String>> tableConfigByTable,
            boolean caseSensitive,
            List<String> partitionKeys,
            List<String> primaryKeys,
            List<ComputedColumn> computedColumns,
            boolean requirePrimaryKeys,
            boolean syncPKeysFromSourceSchema,
            Map<String, List<String>> partitionKeyMultiple,
            CdcMetadataConverter[] metadataConverters) {
        this.tableConfig = tableConfig;
        this.tableConfigByTable = tableConfigByTable;
        this.caseSensitive = caseSensitive;
        this.metadataConverters = metadataConverters;
        this.partitionKeys = partitionKeys;
        this.primaryKeys = primaryKeys;
        this.computedColumns = computedColumns;
        this.requirePrimaryKeys = requirePrimaryKeys;
        this.syncPKeysFromSourceSchema = syncPKeysFromSourceSchema;
        this.partitionKeyMultiple = partitionKeyMultiple;
    }

    public Optional<Schema> build(RichCdcMultiplexRecord record) {
        Schema sourceSchema = record.buildSchema();
        List<String> specifiedPartitionKeys = new ArrayList<>();

        List<String> partitionKeyMultipleList = partitionKeyMultiple.get(record.tableName());
        if (partitionKeyMultipleList != null && !partitionKeyMultipleList.isEmpty()) {
            specifiedPartitionKeys = partitionKeyMultipleList;
        } else if (partitionKeys != null && !partitionKeys.isEmpty()) {
            specifiedPartitionKeys = partitionKeys;
        }

        Schema schema =
                buildPaimonSchema(
                        record.tableName(),
                        specifiedPartitionKeys,
                        primaryKeys,
                        Collections.emptyList(),
                        tableConfigFor(record.tableName()),
                        sourceSchema,
                        metadataConverters,
                        caseSensitive,
                        false,
                        requirePrimaryKeys,
                        syncPKeysFromSourceSchema,
                        true);

        ComputedColumnUtils.validateMetadataComputedColumns(
                computedColumns,
                schema.primaryKeys(),
                sourceFieldsOf(sourceSchema),
                metadataConverters,
                caseSensitive);
        return Optional.of(schema);
    }

    /** Fields of the parsed record that are neither computed nor metadata columns. */
    private List<DataField> sourceFieldsOf(Schema recordSchema) {
        Set<String> derivedColumns = new HashSet<>();
        for (ComputedColumn computedColumn : computedColumns) {
            derivedColumns.add(toLowerCaseIfNeed(computedColumn.columnName(), caseSensitive));
        }
        for (CdcMetadataConverter converter : metadataConverters) {
            derivedColumns.add(toLowerCaseIfNeed(converter.columnName(), caseSensitive));
        }
        return recordSchema.fields().stream()
                .filter(
                        field ->
                                !derivedColumns.contains(
                                        toLowerCaseIfNeed(field.name(), caseSensitive)))
                .collect(Collectors.toList());
    }

    private Map<String, String> tableConfigFor(String sourceTable) {
        Map<String, String> config = new java.util.HashMap<>(tableConfig);
        Map<String, String> override = tableConfigByTable.get(sourceTable);
        if (override != null) {
            config.putAll(override);
        }
        return config;
    }
}
