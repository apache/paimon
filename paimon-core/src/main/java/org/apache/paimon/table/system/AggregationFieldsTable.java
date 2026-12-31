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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.MergeEngine;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.options.VectorIndexOptions;
import org.apache.paimon.predicate.LeafPredicateExtractor;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.ReadonlyTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.ReadOnceTableScan;
import org.apache.paimon.table.source.SingletonSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IteratorRecordReader;
import org.apache.paimon.utils.ProjectedRow;
import org.apache.paimon.utils.SerializationUtils;

import org.apache.paimon.shade.guava30.com.google.common.collect.ArrayListMultimap;
import org.apache.paimon.shade.guava30.com.google.common.collect.Iterators;
import org.apache.paimon.shade.guava30.com.google.common.collect.Multimap;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;

import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;
import static org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction.isSequenceGroupOption;
import static org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction.sequenceGroupOrderingFields;

/** A {@link Table} for showing Aggregation of table. */
public class AggregationFieldsTable implements ReadonlyTable {

    private static final long serialVersionUID = 1L;

    public static final String AGGREGATION_FIELDS = "aggregation_fields";

    private static final List<String> AGGREGATION_OPTION_SUFFIXES =
            Arrays.asList(
                    "." + CoreOptions.AGG_FUNCTION,
                    "." + CoreOptions.IGNORE_RETRACT,
                    "." + CoreOptions.SUM_FAIL_ON_OVERFLOW,
                    "." + CoreOptions.PRODUCT_FAIL_ON_OVERFLOW,
                    "." + CoreOptions.DISTINCT,
                    "." + CoreOptions.COUNT_LIMIT,
                    "." + CoreOptions.NESTED_KEY,
                    "." + CoreOptions.NESTED_SEQUENCE_FIELD,
                    "." + CoreOptions.NESTED_KEY_NULL_STRATEGY,
                    "." + CoreOptions.LIST_AGG_DELIMITER,
                    "." + CoreOptions.MERGE_MAP_TS_FIELD,
                    "." + CoreOptions.MERGE_MAP_OVERWRITE_ON_EQUAL_TS);

    public static final RowType TABLE_TYPE =
            new RowType(
                    Arrays.asList(
                            new DataField(0, "field_name", SerializationUtils.newStringType(false)),
                            new DataField(1, "field_type", SerializationUtils.newStringType(false)),
                            new DataField(2, "function", SerializationUtils.newStringType(true)),
                            new DataField(
                                    3, "function_options", SerializationUtils.newStringType(true)),
                            new DataField(4, "comment", SerializationUtils.newStringType(true))));

    private static final List<String> NON_AGGREGATION_OPTIONS =
            Arrays.asList(
                    CoreOptions.STATS_MODE_SUFFIX,
                    CoreOptions.MAP_STORAGE_LAYOUT,
                    CoreOptions.MAP_SHARED_SHREDDING_MAX_COLUMNS,
                    CoreOptions.MAP_SHARED_SHREDDING_COLUMN_PLACEMENT_POLICY,
                    "index-options",
                    // Legacy field overrides read by CoreOptions and VectorIndexOptions.
                    "pk-btree.index.options",
                    "pk-bitmap.index.options",
                    "pk-multivalue.index.options",
                    "pk-fm.index.options",
                    "pk-full-text.index.options",
                    "pk-vector.index.options",
                    "pk-vector.index.type",
                    "pk-vector.distance.metric");

    private final FileIO fileIO;
    private final Path location;

    private final FileStoreTable dataTable;

    public AggregationFieldsTable(FileStoreTable dataTable) {
        this.fileIO = dataTable.fileIO();
        this.location = dataTable.location();
        this.dataTable = dataTable;
    }

    @Override
    public String name() {
        return location.getName() + SYSTEM_TABLE_SPLITTER + AGGREGATION_FIELDS;
    }

    @Override
    public Identifier identifier() {
        return SystemTableLoader.systemTableIdentifier(dataTable, AGGREGATION_FIELDS);
    }

    @Override
    public RowType rowType() {
        return TABLE_TYPE;
    }

    @Override
    public List<String> primaryKeys() {
        return Collections.singletonList("field_name");
    }

    @Override
    public FileIO fileIO() {
        return fileIO;
    }

    @Override
    public InnerTableScan newScan() {
        return new SchemasScan();
    }

    @Override
    public InnerTableRead newRead() {
        return new SchemasRead(fileIO);
    }

    @Override
    public Table copy(Map<String, String> dynamicOptions) {
        return new AggregationFieldsTable(dataTable.copy(dynamicOptions));
    }

    private class SchemasScan extends ReadOnceTableScan {

        @Override
        public InnerTableScan withFilter(Predicate predicate) {
            return this;
        }

        @Override
        public Plan innerPlan() {
            return () -> Collections.singletonList(new AggregationSplit(location));
        }
    }

    /** {@link Split} implementation for {@link AggregationFieldsTable}. */
    private static class AggregationSplit extends SingletonSplit {

        private static final long serialVersionUID = 1L;

        private final Path location;

        private AggregationSplit(Path location) {
            this.location = location;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            AggregationSplit that = (AggregationSplit) o;
            return Objects.equals(location, that.location);
        }

        @Override
        public int hashCode() {
            return Objects.hash(location);
        }

        @Override
        public OptionalLong mergedRowCount() {
            return OptionalLong.empty();
        }
    }

    /** {@link TableRead} implementation for {@link AggregationFieldsTable}. */
    private class SchemasRead implements InnerTableRead {

        private final FileIO fileIO;
        private RowType readType;
        @Nullable private Predicate predicate;
        private boolean executeFilter = false;

        public SchemasRead(FileIO fileIO) {
            this.fileIO = fileIO;
        }

        @Override
        public InnerTableRead withFilter(Predicate predicate) {
            this.predicate = predicate;
            return this;
        }

        @Override
        public InnerTableRead withReadType(RowType readType) {
            this.readType = readType;
            return this;
        }

        @Override
        public TableRead executeFilter() {
            this.executeFilter = true;
            return this;
        }

        @Override
        public TableRead withIOManager(IOManager ioManager) {
            return this;
        }

        @Override
        public RecordReader<InternalRow> createReader(Split split) {
            if (!(split instanceof AggregationSplit)) {
                throw new IllegalArgumentException("Unsupported split: " + split.getClass());
            }
            TableSchema schemas = dataTable.schemaManager().latest().get();
            Iterator<InternalRow> rows = createInternalRowIterator(schemas);
            Predicate rowFilter =
                    executeFilter
                            ? predicate
                            : LeafPredicateExtractor.rowFilterForTransforms(predicate);
            if (rowFilter != null) {
                rows = Iterators.filter(rows, rowFilter::test);
            }
            if (readType != null) {
                rows =
                        Iterators.transform(
                                rows,
                                row ->
                                        ProjectedRow.from(
                                                        readType, AggregationFieldsTable.TABLE_TYPE)
                                                .replaceRow(row));
            }
            return new IteratorRecordReader<>(rows);
        }

        private Iterator<InternalRow> createInternalRowIterator(TableSchema schema) {
            Map<String, String> options = new LinkedHashMap<>(schema.options());
            Set<String> vectorColumns =
                    new HashSet<>(VectorIndexOptions.columns(Options.fromMap(schema.options())));
            // Match complete keys because both column names and custom options can contain dots.
            for (DataField field : schema.fields()) {
                String prefix = CoreOptions.FIELDS_PREFIX + "." + field.name() + ".";
                for (String option : NON_AGGREGATION_OPTIONS) {
                    options.remove(prefix + option);
                }
                // Flat vector options can also be custom aggregate parameters on other fields.
                if (vectorColumns.contains(field.name())) {
                    options.remove(prefix + "distance.metric");
                    options.remove(prefix + "metric");
                    options.remove(prefix + "nlist");
                }
            }

            Set<String> fields = new HashSet<>(schema.fieldNames());
            Set<String> defaultFields = defaultAggregateFields(schema);
            Multimap<String, String> function =
                    extractFieldMultimap(options, fields, defaultFields, Map.Entry::getValue);
            Multimap<String, String> functionOptions =
                    extractFieldMultimap(options, fields, defaultFields, Map.Entry::getKey);
            List<InternalRow> internalRows = new ArrayList<>();

            GenericRow genericRow;
            for (int i = 0; i < schema.fields().size(); i++) {
                String fieldName = schema.fields().get(i).name();
                genericRow =
                        GenericRow.of(
                                BinaryString.fromString(fieldName),
                                BinaryString.fromString(schema.fields().get(i).type().toString()),
                                BinaryString.fromString(function.get(fieldName).toString()),
                                BinaryString.fromString(functionOptions.get(fieldName).toString()),
                                BinaryString.fromString(schema.fields().get(i).description()));
                internalRows.add(genericRow);
            }
            return internalRows.iterator();
        }
    }

    private static Set<String> defaultAggregateFields(TableSchema schema) {
        if (!schema.options().containsKey(CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key())) {
            return Collections.emptySet();
        }

        Set<String> fields = new HashSet<>(schema.fieldNames());
        fields.removeAll(schema.primaryKeys());
        // Each merge engine handles its ordering fields separately from value aggregation.
        CoreOptions options = CoreOptions.fromMap(schema.options());
        if (options.mergeEngine() == MergeEngine.AGGREGATE) {
            fields.removeAll(options.sequenceField());
        } else if (options.mergeEngine() == MergeEngine.PARTIAL_UPDATE) {
            for (String key : schema.options().keySet()) {
                if (isSequenceGroupOption(key)) {
                    fields.removeAll(sequenceGroupOrderingFields(key));
                }
            }
        }
        return fields;
    }

    protected static Multimap<String, String> extractFieldMultimap(
            Map<String, String> inputMap,
            Function<Map.Entry<String, String>, String> contentSelector) {
        return extractFieldMultimap(
                inputMap, Collections.emptySet(), Collections.emptySet(), contentSelector);
    }

    private static Multimap<String, String> extractFieldMultimap(
            Map<String, String> inputMap,
            Set<String> fields,
            Set<String> defaultFields,
            Function<Map.Entry<String, String>, String> contentSelector) {
        Multimap<String, String> fieldMultimap = ArrayListMultimap.create();

        for (Map.Entry<String, String> entry : inputMap.entrySet()) {
            String[] keys = entry.getKey().split("\\.");
            if (keys.length > 2 && keys[0].equals(CoreOptions.FIELDS_PREFIX)) {
                String fieldKey =
                        keys.length == 3
                                ? keys[1]
                                : fieldName(
                                        entry.getKey(), keys[1], fields, defaultFields, inputMap);
                String content = contentSelector.apply(entry);
                fieldMultimap.put(fieldKey, content);
            }
        }
        return fieldMultimap;
    }

    private static String fieldName(
            String key,
            String firstSegment,
            Set<String> fields,
            Set<String> defaultFields,
            Map<String, String> options) {
        // Both the column name and the option (e.g. sum.fail-on-overflow) can contain dots.
        String path = key.substring(CoreOptions.FIELDS_PREFIX.length() + 1);
        for (String suffix : AGGREGATION_OPTION_SUFFIXES) {
            if (path.endsWith(suffix)) {
                String column = path.substring(0, path.length() - suffix.length());
                // A dropped column can leave its own function and parameters behind.
                if (fields.contains(column) || options.containsKey(aggregateFunctionKey(column))) {
                    return column;
                }

                // Custom options can be nested, e.g. amount.usd.custom.inputs.distinct.
                // Prefer the longest field whose function matches the namespace.
                for (int dot = column.lastIndexOf('.');
                        dot > firstSegment.length();
                        dot = column.lastIndexOf('.', dot - 1)) {
                    String field = column.substring(0, dot);
                    String function = options.get(aggregateFunctionKey(field));
                    if (function == null && defaultFields.contains(field)) {
                        function = options.get(CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key());
                    }
                    if (function != null && path.startsWith(function + ".", dot + 1)) {
                        return field;
                    }
                }
                return firstSegment;
            }
        }
        return firstSegment;
    }

    private static String aggregateFunctionKey(String field) {
        return CoreOptions.FIELDS_PREFIX + "." + field + "." + CoreOptions.AGG_FUNCTION;
    }
}
