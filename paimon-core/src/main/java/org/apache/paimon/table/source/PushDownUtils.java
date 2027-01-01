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

package org.apache.paimon.table.source;

import org.apache.paimon.data.InternalArray;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.stats.SimpleStatsEvolution;
import org.apache.paimon.stats.SimpleStatsEvolutions;
import org.apache.paimon.table.FallbackReadFileStoreTable.FallbackSplit;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeCasts;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TinyIntType;
import org.apache.paimon.utils.InternalRowUtils;

import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;

import static org.apache.paimon.utils.ListUtils.isNullOrEmpty;

/** Utils for pushing downs. */
public class PushDownUtils {

    public static boolean minmaxAvailable(DataType type) {
        // not push down complex type
        // not push down Timestamp because INT96 sort order is undefined,
        // Parquet doesn't return statistics for INT96
        // not push down Parquet Binary because min/max could be truncated
        // (https://issues.apache.org/jira/browse/PARQUET-1685), Parquet Binary
        // could be Spark StringType, BinaryType or DecimalType.
        // not push down for ORC with same reason.
        return type instanceof BooleanType
                || type instanceof TinyIntType
                || type instanceof SmallIntType
                || type instanceof IntType
                || type instanceof BigIntType
                || type instanceof FloatType
                || type instanceof DoubleType
                || type instanceof DateType;
    }

    public static boolean minmaxAvailable(Split split, Set<String> columns) {
        if (!(split instanceof DataSplit) || ofAnotherBranch(split)) {
            return false;
        }

        DataSplit dataSplit = (DataSplit) split;
        if (isNullOrEmpty(columns)) {
            return false;
        }

        if (!dataSplit.rawConvertible()) {
            return false;
        }

        return dataSplit.dataFiles().stream()
                .map(DataFileMeta::valueStatsCols)
                .allMatch(
                        valueStatsCols ->
                                // It means there are all column statistics when valueStatsCols ==
                                // null
                                valueStatsCols == null
                                        || new HashSet<>(valueStatsCols).containsAll(columns));
    }

    /** Returns whether every data file in the split has tight stats. */
    /**
     * Like {@link #minmaxAvailable(Split, Set)}, and additionally requires every data file of the
     * split to carry a min and a max for each column, or to hold only nulls in that column. A file
     * written with {@code stats-mode} {@code counts} for the column is listed in its {@code
     * valueStatsCols} but has no min and max, and {@link DataSplit#minValue} could not tell it
     * apart from a column that is null in every row. A file written before an order-breaking change
     * of the column type, such as STRING to INT, does not qualify either.
     */
    public static boolean minmaxAvailable(
            Split split, Set<String> columns, RowType rowType, SimpleStatsEvolutions evolutions) {
        if (!minmaxAvailable(split, columns)) {
            return false;
        }
        DataSplit dataSplit = (DataSplit) split;
        for (String column : columns) {
            int fieldIndex = rowType.getFieldIndex(column);
            DataField field = rowType.getField(column);
            for (DataFileMeta file : dataSplit.dataFiles()) {
                if (file.rowCount() == 0) {
                    continue;
                }
                SimpleStatsEvolution evolution = evolutions.getOrCreate(file.schemaId());
                if (!evolvedMinMaxAvailable(evolution, field)) {
                    return false;
                }
                SimpleStatsEvolution.Result stats =
                        evolution.evolution(
                                file.valueStats(), file.rowCount(), file.valueStatsCols());
                Object min = InternalRowUtils.get(stats.minValues(), fieldIndex, field.type());
                Object max = InternalRowUtils.get(stats.maxValues(), fieldIndex, field.type());
                if (min != null && max != null) {
                    continue;
                }
                Long nullCount =
                        (Long)
                                InternalRowUtils.get(
                                        stats.nullCounts(), fieldIndex, DataTypes.BIGINT());
                if (nullCount == null || nullCount != file.rowCount()) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Whether the min and max of {@code field} kept by the files that {@code evolution} reads still
     * bound the field's values. Stats evolution casts min and max separately to the current type.
     * Implicit casts between min/max types only widen numbers and keep their order; explicit casts
     * may not: as strings '100' sorts before '2', and INT to TINYINT turns 200 into -56. Unlike
     * filter literals in {@code CastExecutors#castLiteralsWithEvolution}, nothing is cast back to
     * the old type here, as the bounds take the same cast as the rows.
     */
    static boolean evolvedMinMaxAvailable(SimpleStatsEvolution evolution, DataField field) {
        RowType dataRowType = evolution.dataRowType();
        if (!dataRowType.containsField(field.id())) {
            // written before the field was added, so the file holds only nulls for it
            return true;
        }
        DataType dataType = dataRowType.getField(field.id()).type().copy(true);
        return minmaxAvailable(dataType)
                && DataTypeCasts.supportsCast(dataType, field.type().copy(true), false);
    }

    /**
     * The number of rows of the split whose {@code column} is not null, taken from the null counts
     * of its data files, or empty when they cannot tell it exactly: the split needs a merge, rows
     * of a file are deleted (whether a deleted row held a null is not recorded), a file has no null
     * count for the column, a file holds only a part of the columns, the column had another type
     * when a file was written, or the table reads two branches.
     */
    public static OptionalLong nonNullCount(
            Split split, String column, RowType rowType, SimpleStatsEvolutions evolutions) {
        if (!(split instanceof DataSplit)
                || ofAnotherBranch(split)
                || !((DataSplit) split).rawConvertible()
                || !tightBoundsAvailable(split)) {
            return OptionalLong.empty();
        }
        int fieldIndex = rowType.getFieldIndex(column);
        DataField field = rowType.getField(column);
        long count = 0;
        for (DataFileMeta file : ((DataSplit) split).dataFiles()) {
            SimpleStatsEvolution evolution = evolutions.getOrCreate(file.schemaId());
            RowType dataRowType = evolution.dataRowType();
            if (!dataRowType.containsField(field.id())) {
                // written before the field was added, so the file holds only nulls for it
                continue;
            }
            List<String> statsCols = file.valueStatsCols();
            InternalArray nullCounts = file.valueStats().nullCounts();
            // null counts listed by name leave a null for a field they lack; listed by position
            // they have to be those of every field of the file
            if (file.writeCols() != null
                    || !dataRowType.getField(field.id()).type().equalsIgnoreNullable(field.type())
                    || (statsCols == null && nullCounts.size() != dataRowType.getFieldCount())) {
                return OptionalLong.empty();
            }
            Long nullCount =
                    (Long)
                            InternalRowUtils.get(
                                    evolution.evolution(nullCounts, file.rowCount(), statsCols),
                                    fieldIndex,
                                    DataTypes.BIGINT());
            if (nullCount == null || nullCount < 0 || nullCount > file.rowCount()) {
                return OptionalLong.empty();
            }
            count += file.rowCount() - nullCount;
        }
        return OptionalLong.of(count);
    }

    /**
     * A table that reads two branches hands out splits of both, and the schema id of a data file
     * counts in the branch that wrote it: resolved in the schemas of the other branch, its
     * statistics would be mapped to the wrong fields.
     */
    private static boolean ofAnotherBranch(Split split) {
        return split instanceof FallbackSplit;
    }

    public static boolean tightBoundsAvailable(Split split) {
        if (!(split instanceof DataSplit)) {
            return false;
        }
        DataSplit dataSplit = (DataSplit) split;
        List<DataFileMeta> files = dataSplit.dataFiles();
        List<DeletionFile> dvs = dataSplit.deletionFiles().orElse(null);
        for (int i = 0; i < files.size(); i++) {
            DeletionFile dv = dvs == null ? null : dvs.get(i);
            if (!DvAwareStats.isTightBounds(files.get(i), dv)) {
                return false;
            }
        }
        return true;
    }
}
