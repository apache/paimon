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

import org.apache.paimon.flink.action.cdc.utils.DfsSort;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.utils.Preconditions;

import org.apache.flink.api.java.tuple.Tuple2;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.utils.StringUtils.toLowerCaseIfNeed;

/** Utility methods for {@link ComputedColumn}, such as build. */
public class ComputedColumnUtils {

    /** Expressions whose first argument is a literal value rather than a referenced field. */
    private static final Set<String> LITERAL_ARGUMENT_EXPRESSIONS =
            new HashSet<>(
                    Arrays.asList(
                            Expression.ExpressionFunction.CAST.name().toLowerCase(Locale.ROOT),
                            Expression.ExpressionFunction.NOW.name().toLowerCase(Locale.ROOT)));

    public static List<ComputedColumn> buildComputedColumns(
            List<String> computedColumnArgs, List<DataField> physicFields) {
        return buildComputedColumns(computedColumnArgs, physicFields, true);
    }

    /**
     * Column names and expression arguments are kept as given. When the catalog is
     * case-insensitive, names are only case-converted where they are matched: in the dependency
     * sort, in the type lookup of referenced fields and in the lookup of the referenced field in
     * source records.
     */
    public static List<ComputedColumn> buildComputedColumns(
            List<String> computedColumnArgs, List<DataField> physicFields, boolean caseSensitive) {
        return buildComputedColumns(
                computedColumnArgs, physicFields, new CdcMetadataConverter[0], caseSensitive);
    }

    /** Builds computed columns from physical fields and configured metadata columns. */
    public static List<ComputedColumn> buildComputedColumns(
            List<String> computedColumnArgs,
            List<DataField> physicFields,
            CdcMetadataConverter[] metadataConverters,
            boolean caseSensitive) {
        return buildComputedColumns(
                computedColumnArgs, physicFields, metadataConverters, caseSensitive, false);
    }

    /**
     * Builds computed columns from physical fields and configured metadata columns.
     *
     * @param allowUnresolved whether a reference to a field that isn't known yet is accepted. When
     *     true, such a column - and every column depending on it - is returned unresolved, carrying
     *     only the referenced field name. This is used by database synchronization of record-driven
     *     sources, where the fields of a table are only known when its first record arrives.
     */
    public static List<ComputedColumn> buildComputedColumns(
            List<String> computedColumnArgs,
            List<DataField> physicFields,
            CdcMetadataConverter[] metadataConverters,
            boolean caseSensitive,
            boolean allowUnresolved) {
        Map<String, DataType> typeMapping =
                physicFields.stream()
                        .collect(
                                Collectors.toMap(
                                        field -> toLowerCaseIfNeed(field.name(), caseSensitive),
                                        DataField::type,
                                        (v1, v2) -> v2));

        for (CdcMetadataConverter converter : metadataConverters) {
            typeMapping.putIfAbsent(
                    toLowerCaseIfNeed(converter.columnName(), caseSensitive), converter.dataType());
        }

        // sort computed column args by dependencies
        LinkedHashMap<String, Tuple2<String, String[]>> sortedArgs =
                sortComputedColumnArgs(computedColumnArgs, caseSensitive);

        List<ComputedColumn> computedColumns = new ArrayList<>();
        for (Map.Entry<String, Tuple2<String, String[]>> columnArg : sortedArgs.entrySet()) {
            String columnName = columnArg.getKey().trim();
            String exprName = columnArg.getValue().f0.trim();
            String[] args = columnArg.getValue().f1;

            if (allowUnresolved
                    && referencesUnknownField(typeMapping, caseSensitive, exprName, args)) {
                // The type of this column is unknown: columns depending on it stay unresolved too,
                // as their referenced field is still absent from the type mapping.
                computedColumns.add(
                        ComputedColumn.unresolved(columnName, args[0].trim(), caseSensitive));
                continue;
            }

            Expression expr = Expression.create(typeMapping, caseSensitive, exprName, args);
            ComputedColumn cmpColumn = new ComputedColumn(columnName, expr, caseSensitive);
            computedColumns.add(cmpColumn);

            // remember the column type for later reference by other computed columns, in the form
            // ReferencedField looks it up
            typeMapping.put(toLowerCaseIfNeed(columnName, caseSensitive), cmpColumn.columnType());
        }

        return computedColumns;
    }

    /**
     * Whether the expression reads a field that is neither a physical field, a metadata column nor
     * a computed column defined before it. Unknown expressions are reported by {@link
     * Expression#create} instead, so they are not treated as unresolved here.
     */
    private static boolean referencesUnknownField(
            Map<String, DataType> typeMapping,
            boolean caseSensitive,
            String exprName,
            String[] args) {
        if (Expression.ExpressionFunction.creator(exprName) == null
                || LITERAL_ARGUMENT_EXPRESSIONS.contains(exprName.toLowerCase(Locale.ROOT))) {
            return false;
        }
        return !typeMapping.containsKey(toLowerCaseIfNeed(args[0].trim(), caseSensitive));
    }

    /**
     * Rejects computed columns that read metadata for targets with primary keys, and marks all
     * computed columns so that a later fallback to a metadata value fails when records are parsed.
     *
     * <p>{@code sourceFields} are the fields of the target that exist before computed columns and
     * metadata columns are appended. A reference that matches both a source field and a metadata
     * column is resolved from the source field and is accepted.
     */
    public static void validateMetadataComputedColumns(
            List<ComputedColumn> computedColumns,
            List<String> targetPrimaryKeys,
            List<DataField> sourceFields,
            CdcMetadataConverter[] metadataConverters,
            boolean caseSensitive) {
        if (targetPrimaryKeys.isEmpty()) {
            return;
        }

        Set<String> metadataNames =
                Arrays.stream(metadataConverters)
                        .map(converter -> toLowerCaseIfNeed(converter.columnName(), caseSensitive))
                        .collect(Collectors.toSet());
        Set<String> availableFields =
                sourceFields.stream()
                        .map(field -> toLowerCaseIfNeed(field.name(), caseSensitive))
                        .collect(Collectors.toSet());
        for (ComputedColumn column : computedColumns) {
            column.disallowMetadataReferences();
            String reference = column.fieldReference();
            if (reference != null) {
                String name = toLowerCaseIfNeed(reference, caseSensitive);
                if (metadataNames.contains(name) && !availableFields.contains(name)) {
                    column.checkMetadataReferenceAllowed();
                }
            }
            availableFields.add(toLowerCaseIfNeed(column.columnName(), caseSensitive));
        }
    }

    private static LinkedHashMap<String, Tuple2<String, String[]>> sortComputedColumnArgs(
            List<String> computedColumnArgs, boolean caseSensitive) {
        // Only the keys used for the dependency sort are case-converted. Names and arguments stay
        // as typed: literals such as the date_format pattern must reach the expression unchanged.
        LinkedHashMap<String, Tuple2<String, String[]>> eqMap = new LinkedHashMap<>();
        LinkedHashMap<String, String> refMap = new LinkedHashMap<>();
        Map<String, String> originalNames = new HashMap<>();
        for (String arg : computedColumnArgs) {
            String[] kv = arg.split("=");
            if (kv.length != 2) {
                throw new IllegalArgumentException(
                        String.format(
                                "Invalid computed column argument: %s. Please use format 'column-name=expr-name(args, ...)'.",
                                arg));
            }
            String columnName = kv[0].trim();
            String expression = kv[1].trim();
            // parse expression
            int left = expression.indexOf('(');
            int right = expression.indexOf(')');
            Preconditions.checkArgument(
                    left > 0 && right > left,
                    String.format(
                            "Invalid expression: %s. Please use format 'expr-name(args, ...)'.",
                            expression));
            String exprName = expression.substring(0, left);
            String[] args = expression.substring(left + 1, right).split(",");

            String sortName = toLowerCaseIfNeed(columnName, caseSensitive);
            eqMap.put(columnName, Tuple2.of(exprName, args));
            // args[0] may be empty string, eg. "cal_col=now()"
            refMap.put(sortName, toLowerCaseIfNeed(args[0].trim(), caseSensitive));
            originalNames.put(sortName, columnName);
        }

        List<String> sortedKeys = DfsSort.sortKeys(refMap);

        LinkedHashMap<String, Tuple2<String, String[]>> sortedMap =
                new LinkedHashMap<>(refMap.size());
        for (String key : sortedKeys) {
            String columnName = originalNames.get(key);
            sortedMap.put(columnName, eqMap.get(columnName));
        }
        return sortedMap;
    }
}
