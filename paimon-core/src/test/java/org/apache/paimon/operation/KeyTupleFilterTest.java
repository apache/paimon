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

package org.apache.paimon.operation;

import org.apache.paimon.data.BinaryArray;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.apache.paimon.stats.SimpleStats.EMPTY_STATS;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link KeyTupleFilter}. */
public class KeyTupleFilterTest {

    @Test
    public void testTwoColumnCrossPrefixBoundaryPruning() {
        TableSchema schema =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "k0", DataTypes.INT().notNull()),
                                new DataField(1, "k1", DataTypes.BIGINT().notNull()),
                                new DataField(2, "v", DataTypes.STRING())),
                        Collections.emptyList(),
                        Arrays.asList("k0", "k1"));
        RowType pkType = schema.logicalTrimmedPrimaryKeysType();
        PredicateBuilder pb = new PredicateBuilder(pkType);

        // File 1: [(1, 100), (2, 10)] -> column-wise stats k0 in [1,2], k1 in [10,100]
        // File 2: [(2, 20), (3, 50)]  -> column-wise stats k0 in [2,3], k1 in [20,50]
        ManifestEntry file1 = entry(0, 0L, serialize(pkType, 1, 100L), serialize(pkType, 2, 10L));
        ManifestEntry file2 = entry(0, 0L, serialize(pkType, 2, 20L), serialize(pkType, 3, 50L));

        Predicate predicate = PredicateBuilder.and(pb.equal(0, 2), pb.equal(1, 30L));
        KeyTupleFilter filter = KeyTupleFilter.create(predicate, schema);
        assertThat(filter).isNotNull();
        assertThat(filter.effectivePrefixLength()).isEqualTo(2);

        // Per-column keyStats keeps both files, whereas tuple pruning drops file1.
        SimpleStats file1ColStats =
                new SimpleStats(
                        serialize(pkType, 1, 10L),
                        serialize(pkType, 2, 100L),
                        BinaryArray.fromLongArray(new Long[] {0L, 0L}));
        assertThat(
                        predicate.test(
                                2L,
                                file1ColStats.minValues(),
                                file1ColStats.maxValues(),
                                file1ColStats.nullCounts()))
                .isTrue();
        assertThat(filter.test(file1)).isFalse();
        assertThat(filter.test(file2)).isTrue();

        // Exact boundary checks: (2, 10) keeps file1 only, (2, 20) keeps file2 only,
        // gap (2, 15) prunes both.
        KeyTupleFilter atMax1 =
                KeyTupleFilter.create(
                        PredicateBuilder.and(pb.equal(0, 2), pb.equal(1, 10L)), schema);
        assertThat(atMax1.test(file1)).isTrue();
        assertThat(atMax1.test(file2)).isFalse();

        KeyTupleFilter atMin2 =
                KeyTupleFilter.create(
                        PredicateBuilder.and(pb.equal(0, 2), pb.equal(1, 20L)), schema);
        assertThat(atMin2.test(file1)).isFalse();
        assertThat(atMin2.test(file2)).isTrue();

        KeyTupleFilter inGap =
                KeyTupleFilter.create(
                        PredicateBuilder.and(pb.equal(0, 2), pb.equal(1, 15L)), schema);
        assertThat(inGap.test(file1)).isFalse();
        assertThat(inGap.test(file2)).isFalse();
    }

    @Test
    public void testThreeColumnPrefixAndOutOfOrderAnd() {
        TableSchema schema =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "k0", DataTypes.INT().notNull()),
                                new DataField(1, "k1", DataTypes.STRING().notNull()),
                                new DataField(2, "k2", DataTypes.BIGINT().notNull()),
                                new DataField(3, "v", DataTypes.INT())),
                        Collections.emptyList(),
                        Arrays.asList("k0", "k1", "k2"));
        RowType pkType = schema.logicalTrimmedPrimaryKeysType();
        PredicateBuilder pb = new PredicateBuilder(pkType);

        ManifestEntry file1 =
                entry(
                        0,
                        0L,
                        serialize(pkType, 1, BinaryString.fromString("z"), 999L),
                        serialize(pkType, 2, BinaryString.fromString("b"), 40L));
        ManifestEntry file2 =
                entry(
                        0,
                        0L,
                        serialize(pkType, 2, BinaryString.fromString("b"), 45L),
                        serialize(pkType, 2, BinaryString.fromString("b"), 60L));
        ManifestEntry file3 =
                entry(
                        0,
                        0L,
                        serialize(pkType, 2, BinaryString.fromString("b"), 61L),
                        serialize(pkType, 3, BinaryString.fromString("a"), 1L));

        // Out-of-order AND conjuncts: k2, k0, k1.
        Predicate fullPrefix =
                PredicateBuilder.and(
                        pb.equal(2, 50L),
                        pb.equal(0, 2),
                        pb.equal(1, BinaryString.fromString("b")));
        KeyTupleFilter fullFilter = KeyTupleFilter.create(fullPrefix, schema);
        assertThat(fullFilter).isNotNull();
        assertThat(fullFilter.effectivePrefixLength()).isEqualTo(3);
        assertThat(fullFilter.test(file1)).isFalse();
        assertThat(fullFilter.test(file2)).isTrue();
        assertThat(fullFilter.test(file3)).isFalse();

        // Two-column prefix on 3-column PK: k0 = 2 AND k1 = 'b'.
        Predicate twoColPrefix =
                PredicateBuilder.and(pb.equal(1, BinaryString.fromString("b")), pb.equal(0, 2));
        KeyTupleFilter prefixFilter = KeyTupleFilter.create(twoColPrefix, schema);
        assertThat(prefixFilter).isNotNull();
        assertThat(prefixFilter.effectivePrefixLength()).isEqualTo(2);

        ManifestEntry beforePrefix =
                entry(
                        0,
                        0L,
                        serialize(pkType, 1, BinaryString.fromString("z"), 10L),
                        serialize(pkType, 2, BinaryString.fromString("a"), 999L));
        ManifestEntry afterPrefix =
                entry(
                        0,
                        0L,
                        serialize(pkType, 2, BinaryString.fromString("c"), 0L),
                        serialize(pkType, 3, BinaryString.fromString("a"), 0L));
        assertThat(prefixFilter.test(beforePrefix)).isFalse();
        assertThat(prefixFilter.test(file1)).isTrue();
        assertThat(prefixFilter.test(file2)).isTrue();
        assertThat(prefixFilter.test(file3)).isTrue();
        assertThat(prefixFilter.test(afterPrefix)).isFalse();
    }

    @Test
    public void testMissingMiddleColumnStopsPrefix() {
        TableSchema schema3 =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "k0", DataTypes.INT().notNull()),
                                new DataField(1, "k1", DataTypes.INT().notNull()),
                                new DataField(2, "k2", DataTypes.INT().notNull())),
                        Collections.emptyList(),
                        Arrays.asList("k0", "k1", "k2"));
        PredicateBuilder pb3 = new PredicateBuilder(schema3.logicalTrimmedPrimaryKeysType());
        // Missing k1: only k0 is contiguous (length 1 < 2), so tuple filter does not activate.
        assertThat(
                        KeyTupleFilter.create(
                                PredicateBuilder.and(pb3.equal(0, 2), pb3.equal(2, 50)), schema3))
                .isNull();

        TableSchema schema4 =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "k0", DataTypes.INT().notNull()),
                                new DataField(1, "k1", DataTypes.INT().notNull()),
                                new DataField(2, "k2", DataTypes.INT().notNull()),
                                new DataField(3, "k3", DataTypes.INT().notNull())),
                        Collections.emptyList(),
                        Arrays.asList("k0", "k1", "k2", "k3"));
        RowType pk4 = schema4.logicalTrimmedPrimaryKeysType();
        PredicateBuilder pb4 = new PredicateBuilder(pk4);
        // Missing k2: stops at prefix length 2 (k0, k1).
        KeyTupleFilter filter =
                KeyTupleFilter.create(
                        PredicateBuilder.and(pb4.equal(0, 2), pb4.equal(1, 10), pb4.equal(3, 99)),
                        schema4);
        assertThat(filter).isNotNull();
        assertThat(filter.effectivePrefixLength()).isEqualTo(2);
        assertThat(
                        filter.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pk4, 1, 50, 0, 0),
                                        serialize(pk4, 2, 9, 99, 99))))
                .isFalse();
        assertThat(
                        filter.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pk4, 2, 10, 0, 0),
                                        serialize(pk4, 2, 10, 5, 5))))
                .isTrue();
    }

    @Test
    public void testTrailingRangeBoundsAndBetween() {
        TableSchema schema =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "k0", DataTypes.INT().notNull()),
                                new DataField(1, "k1", DataTypes.INT().notNull()),
                                new DataField(2, "k2", DataTypes.INT().notNull())),
                        Collections.emptyList(),
                        Arrays.asList("k0", "k1", "k2"));
        RowType pkType = schema.logicalTrimmedPrimaryKeysType();
        PredicateBuilder pb = new PredicateBuilder(pkType);

        // k0 = 2 AND k1 > 20
        KeyTupleFilter gt =
                KeyTupleFilter.create(
                        PredicateBuilder.and(pb.equal(0, 2), pb.greaterThan(1, 20)), schema);
        assertThat(gt).isNotNull();
        assertThat(gt.effectivePrefixLength()).isEqualTo(2);
        assertThat(gt.test(entry(0, 0L, serialize(pkType, 1, 100, 0), serialize(pkType, 2, 20, 9))))
                .isFalse();
        assertThat(gt.test(entry(0, 0L, serialize(pkType, 1, 100, 0), serialize(pkType, 2, 21, 0))))
                .isTrue();
        assertThat(gt.test(entry(0, 0L, serialize(pkType, 3, 0, 0), serialize(pkType, 4, 100, 0))))
                .isFalse();

        // k0 = 2 AND k1 >= 20
        KeyTupleFilter gte =
                KeyTupleFilter.create(
                        PredicateBuilder.and(pb.equal(0, 2), pb.greaterOrEqual(1, 20)), schema);
        assertThat(
                        gte.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pkType, 1, 100, 0),
                                        serialize(pkType, 2, 20, 0))))
                .isTrue();
        assertThat(
                        gte.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pkType, 1, 100, 0),
                                        serialize(pkType, 2, 19, 9))))
                .isFalse();

        // k0 = 2 AND k1 < 20 (prunes cross-prefix neighbor [(2, 20, 0), (3, 5, 0)])
        KeyTupleFilter lt =
                KeyTupleFilter.create(
                        PredicateBuilder.and(pb.equal(0, 2), pb.lessThan(1, 20)), schema);
        assertThat(lt.test(entry(0, 0L, serialize(pkType, 2, 20, 0), serialize(pkType, 3, 5, 0))))
                .isFalse();
        assertThat(lt.test(entry(0, 0L, serialize(pkType, 2, 19, 9), serialize(pkType, 3, 5, 0))))
                .isTrue();
        assertThat(lt.test(entry(0, 0L, serialize(pkType, 1, 0, 0), serialize(pkType, 1, 99, 0))))
                .isFalse();

        // k0 = 2 AND k1 <= 20
        KeyTupleFilter lte =
                KeyTupleFilter.create(
                        PredicateBuilder.and(pb.equal(0, 2), pb.lessOrEqual(1, 20)), schema);
        assertThat(lte.test(entry(0, 0L, serialize(pkType, 2, 20, 0), serialize(pkType, 3, 5, 0))))
                .isTrue();
        assertThat(lte.test(entry(0, 0L, serialize(pkType, 2, 21, 0), serialize(pkType, 3, 5, 0))))
                .isFalse();

        // k0 = 2 AND k1 >= 20 AND k1 <= 40 (PredicateBuilder.and folds this to Between)
        KeyTupleFilter between =
                KeyTupleFilter.create(
                        PredicateBuilder.and(
                                pb.equal(0, 2), pb.greaterOrEqual(1, 20), pb.lessOrEqual(1, 40)),
                        schema);
        assertThat(between).isNotNull();
        assertThat(
                        between.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pkType, 1, 100, 0),
                                        serialize(pkType, 2, 19, 9))))
                .isFalse();
        assertThat(
                        between.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pkType, 1, 100, 0),
                                        serialize(pkType, 2, 20, 0))))
                .isTrue();
        assertThat(
                        between.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pkType, 2, 40, 0),
                                        serialize(pkType, 3, 5, 0))))
                .isTrue();
        assertThat(
                        between.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pkType, 2, 41, 0),
                                        serialize(pkType, 3, 5, 0))))
                .isFalse();

        // Multiple bounds tightening: k0 = 2 AND k1 >= 10 AND k1 > 10 AND k1 <= 30 AND k1 < 30
        KeyTupleFilter tightened =
                KeyTupleFilter.create(
                        PredicateBuilder.and(
                                pb.equal(0, 2),
                                pb.greaterOrEqual(1, 10),
                                pb.greaterThan(1, 10),
                                pb.lessOrEqual(1, 30),
                                pb.lessThan(1, 30)),
                        schema);
        assertThat(
                        tightened.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pkType, 1, 50, 0),
                                        serialize(pkType, 2, 10, 9))))
                .isFalse();
        assertThat(
                        tightened.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pkType, 2, 30, 0),
                                        serialize(pkType, 3, 5, 0))))
                .isFalse();
        assertThat(
                        tightened.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pkType, 2, 15, 0),
                                        serialize(pkType, 2, 25, 0))))
                .isTrue();

        // 3-col: k0 = 2 AND k1 = 10 AND k2 > 50 prunes both left neighbor and right cross-prefix
        // neighbor via upper prefix (2, 10).
        KeyTupleFilter eq2Range3 =
                KeyTupleFilter.create(
                        PredicateBuilder.and(
                                pb.equal(0, 2), pb.equal(1, 10), pb.greaterThan(2, 50)),
                        schema);
        assertThat(eq2Range3).isNotNull();
        assertThat(eq2Range3.effectivePrefixLength()).isEqualTo(3);
        assertThat(
                        eq2Range3.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pkType, 1, 50, 100),
                                        serialize(pkType, 2, 10, 50))))
                .isFalse();
        assertThat(
                        eq2Range3.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pkType, 2, 10, 60),
                                        serialize(pkType, 2, 10, 90))))
                .isTrue();
        assertThat(
                        eq2Range3.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(pkType, 2, 11, 0),
                                        serialize(pkType, 3, 0, 100))))
                .isFalse();
    }

    @Test
    public void testNonApplicablePredicatesReturnNull() {
        // Single-column trimmed PK (partitioned table where pk = (dt, k0)).
        TableSchema singleTrimmedPk =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "dt", DataTypes.STRING().notNull()),
                                new DataField(1, "k0", DataTypes.INT().notNull()),
                                new DataField(2, "v", DataTypes.INT())),
                        Collections.singletonList("dt"),
                        Arrays.asList("dt", "k0"));
        PredicateBuilder pbSingle =
                new PredicateBuilder(singleTrimmedPk.logicalTrimmedPrimaryKeysType());
        assertThat(KeyTupleFilter.create(pbSingle.equal(0, 1), singleTrimmedPk)).isNull();

        TableSchema compositeSchema =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "k0", DataTypes.INT().notNull()),
                                new DataField(1, "k1", DataTypes.INT().notNull())),
                        Collections.emptyList(),
                        Arrays.asList("k0", "k1"));
        PredicateBuilder pb = new PredicateBuilder(compositeSchema.logicalTrimmedPrimaryKeysType());

        assertThat(KeyTupleFilter.create(null, compositeSchema)).isNull();
        assertThat(KeyTupleFilter.create(pb.equal(0, 1), compositeSchema)).isNull();
        assertThat(KeyTupleFilter.create(pb.equal(1, 10), compositeSchema)).isNull();
        assertThat(
                        KeyTupleFilter.create(
                                PredicateBuilder.or(
                                        PredicateBuilder.and(pb.equal(0, 1), pb.equal(1, 10)),
                                        PredicateBuilder.and(pb.equal(0, 2), pb.equal(1, 20))),
                                compositeSchema))
                .isNull();
        assertThat(
                        KeyTupleFilter.create(
                                PredicateBuilder.and(pb.equal(0, 1), pb.notEqual(1, 10)),
                                compositeSchema))
                .isNull();
        assertThat(
                        KeyTupleFilter.create(
                                PredicateBuilder.and(pb.equal(0, 1), pb.isNull(1)),
                                compositeSchema))
                .isNull();
        assertThat(
                        KeyTupleFilter.create(
                                PredicateBuilder.and(pb.equal(0, 1), pb.equal(1, null)),
                                compositeSchema))
                .isNull();
        assertThat(
                        KeyTupleFilter.create(
                                PredicateBuilder.and(pb.greaterThan(0, 1), pb.greaterThan(1, 10)),
                                compositeSchema))
                .isNull();
        // Mismatched literal Java class (String instead of BinaryString) safely ignored.
        TableSchema strSchema =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "k0", DataTypes.INT().notNull()),
                                new DataField(1, "k1", DataTypes.STRING().notNull())),
                        Collections.emptyList(),
                        Arrays.asList("k0", "k1"));
        Predicate badLiteral =
                PredicateBuilder.and(
                        new PredicateBuilder(strSchema.logicalTrimmedPrimaryKeysType()).equal(0, 1),
                        new LeafPredicate(
                                Equal.INSTANCE,
                                DataTypes.STRING(),
                                1,
                                "k1",
                                Collections.singletonList("plain-java-string")));
        assertThat(KeyTupleFilter.create(badLiteral, strSchema)).isNull();
    }

    @Test
    public void testPartitionedCompositePrimaryKeyAndDiverseTypes() {
        TableSchema schema =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "dt", DataTypes.STRING().notNull()),
                                new DataField(1, "k_dec", DataTypes.DECIMAL(10, 2).notNull()),
                                new DataField(2, "k_ts", DataTypes.TIMESTAMP(6).notNull()),
                                new DataField(3, "k_bin", DataTypes.VARBINARY(16).notNull())),
                        Collections.singletonList("dt"),
                        Arrays.asList("dt", "k_dec", "k_ts", "k_bin"));
        RowType pkType = schema.logicalTrimmedPrimaryKeysType();
        PredicateBuilder pb = new PredicateBuilder(pkType);

        Decimal d1 = Decimal.fromBigDecimal(new BigDecimal("10.00"), 10, 2);
        Decimal d2 = Decimal.fromBigDecimal(new BigDecimal("20.50"), 10, 2);
        Timestamp ts1 = Timestamp.fromEpochMillis(1000L, 100_000);
        Timestamp ts2 = Timestamp.fromEpochMillis(1000L, 200_000);
        Timestamp ts3 = Timestamp.fromEpochMillis(1000L, 300_000);
        byte[] binQuery = new byte[] {0x01, 0x05};

        Predicate predicate =
                PredicateBuilder.and(pb.equal(0, d2), pb.equal(1, ts2), pb.equal(2, binQuery));
        KeyTupleFilter filter = KeyTupleFilter.create(predicate, schema);
        assertThat(filter).isNotNull();

        // Mutating caller byte[] must not corrupt defensive copy inside KeyTupleFilter.
        binQuery[1] = 0x7f;

        ManifestEntry before =
                entry(
                        0,
                        0L,
                        serialize(pkType, d1, ts3, new byte[] {0x01, 0x09}),
                        serialize(pkType, d2, ts2, new byte[] {0x01, 0x04}));
        ManifestEntry matching =
                entry(
                        0,
                        0L,
                        serialize(pkType, d2, ts2, new byte[] {0x01, 0x05}),
                        serialize(pkType, d2, ts3, new byte[] {0x01, 0x01}));
        ManifestEntry after =
                entry(
                        0,
                        0L,
                        serialize(pkType, d2, ts2, new byte[] {0x01, 0x06}),
                        serialize(pkType, d2, ts3, new byte[] {0x01, 0x09}));

        assertThat(filter.test(before)).isFalse();
        assertThat(filter.test(matching)).isTrue();
        assertThat(filter.test(after)).isFalse();

        // Also verify finite DOUBLE, DATE, BOOLEAN, compact TIMESTAMP(3) (including sub-millis
        // precision), and non-compact DECIMAL(24, 4) keys.
        TableSchema numericSchema =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "k_bool", DataTypes.BOOLEAN().notNull()),
                                new DataField(1, "k_date", DataTypes.DATE().notNull()),
                                new DataField(2, "k_dbl", DataTypes.DOUBLE().notNull())),
                        Collections.emptyList(),
                        Arrays.asList("k_bool", "k_date", "k_dbl"));
        RowType numPk = numericSchema.logicalTrimmedPrimaryKeysType();
        PredicateBuilder pbNum = new PredicateBuilder(numPk);
        KeyTupleFilter numFilter =
                KeyTupleFilter.create(
                        PredicateBuilder.and(
                                pbNum.equal(0, true), pbNum.equal(1, 20000), pbNum.equal(2, 3.5d)),
                        numericSchema);
        assertThat(numFilter).isNotNull();
        assertThat(
                        numFilter.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(numPk, false, 25000, 9.5d),
                                        serialize(numPk, true, 20000, 2.5d))))
                .isFalse();
        assertThat(
                        numFilter.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(numPk, true, 20000, 3.0d),
                                        serialize(numPk, true, 20001, 1.0d))))
                .isTrue();

        TableSchema compactTsAndWideDecSchema =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "k_ts3", DataTypes.TIMESTAMP(3).notNull()),
                                new DataField(1, "k_dec24", DataTypes.DECIMAL(24, 4).notNull())),
                        Collections.emptyList(),
                        Arrays.asList("k_ts3", "k_dec24"));
        RowType tsDecPk = compactTsAndWideDecSchema.logicalTrimmedPrimaryKeysType();
        PredicateBuilder pbTsDec = new PredicateBuilder(tsDecPk);
        Timestamp compactTs = Timestamp.fromEpochMillis(5000L);
        Decimal wideDec1 =
                Decimal.fromBigDecimal(new BigDecimal("12345678901234567890.1000"), 24, 4);
        Decimal wideDec2 =
                Decimal.fromBigDecimal(new BigDecimal("12345678901234567890.2000"), 24, 4);
        Decimal wideDec3 =
                Decimal.fromBigDecimal(new BigDecimal("12345678901234567890.3000"), 24, 4);
        KeyTupleFilter tsDecFilter =
                KeyTupleFilter.create(
                        PredicateBuilder.and(
                                pbTsDec.equal(0, compactTs), pbTsDec.equal(1, wideDec2)),
                        compactTsAndWideDecSchema);
        assertThat(tsDecFilter).isNotNull();
        assertThat(
                        tsDecFilter.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(
                                                tsDecPk,
                                                Timestamp.fromEpochMillis(4000L),
                                                wideDec3),
                                        serialize(tsDecPk, compactTs, wideDec1))))
                .isFalse();
        assertThat(
                        tsDecFilter.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(tsDecPk, compactTs, wideDec2),
                                        serialize(
                                                tsDecPk,
                                                Timestamp.fromEpochMillis(6000L),
                                                wideDec1))))
                .isTrue();

        // Compact TIMESTAMP(3) queried with a non-zero sub-millisecond literal preserves full
        // Timestamp ordering without truncating nanos to 0.
        KeyTupleFilter subMillisFilter =
                KeyTupleFilter.create(
                        PredicateBuilder.and(
                                pbTsDec.equal(0, Timestamp.fromEpochMillis(5000L, 500)),
                                pbTsDec.equal(1, wideDec1)),
                        compactTsAndWideDecSchema);
        assertThat(subMillisFilter).isNotNull();
        assertThat(
                        subMillisFilter.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(tsDecPk, compactTs, wideDec1),
                                        serialize(tsDecPk, compactTs, wideDec3))))
                .isFalse();

        // Defensively copy BinaryString literals so caller mutation of backing bytes cannot alter
        // filter decisions.
        TableSchema strSchema =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "k0", DataTypes.INT().notNull()),
                                new DataField(1, "k1", DataTypes.STRING().notNull())),
                        Collections.emptyList(),
                        Arrays.asList("k0", "k1"));
        RowType strPk = strSchema.logicalTrimmedPrimaryKeysType();
        PredicateBuilder pbStr = new PredicateBuilder(strPk);
        byte[] backingBytes = "mid".getBytes(StandardCharsets.UTF_8);
        BinaryString mutableQueryStr = BinaryString.fromBytes(backingBytes);
        KeyTupleFilter strFilter =
                KeyTupleFilter.create(
                        PredicateBuilder.and(pbStr.equal(0, 2), pbStr.equal(1, mutableQueryStr)),
                        strSchema);
        assertThat(strFilter).isNotNull();
        backingBytes[0] = 'z';
        assertThat(
                        strFilter.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(strPk, 2, BinaryString.fromString("maa")),
                                        serialize(strPk, 2, BinaryString.fromString("mzz")))))
                .isTrue();
        assertThat(
                        strFilter.test(
                                entry(
                                        0,
                                        0L,
                                        serialize(strPk, 1, BinaryString.fromString("zzz")),
                                        serialize(strPk, 2, BinaryString.fromString("maa")))))
                .isFalse();
    }

    @Test
    public void testCopiedFilesWithWriteColsBypassTuplePruning() {
        // Scenario 1: Source PK (a, b) file with bounds [(1, 100), (2, 1)] copied into target PK
        // (b, a) with writeCols materialized and schemaId rebound to target schema.
        TableSchema reorderedTarget =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "a", DataTypes.INT().notNull()),
                                new DataField(1, "b", DataTypes.INT().notNull())),
                        Collections.emptyList(),
                        Arrays.asList("b", "a"));
        RowType targetPk = reorderedTarget.logicalTrimmedPrimaryKeysType();
        PredicateBuilder pbReordered = new PredicateBuilder(targetPk);
        // Query a = 2 AND b = 1 -> target tuple (b=1, a=2) compares below source minKey (1, 100).
        KeyTupleFilter reorderedFilter =
                KeyTupleFilter.create(
                        PredicateBuilder.and(pbReordered.equal(0, 1), pbReordered.equal(1, 2)),
                        reorderedTarget);
        assertThat(reorderedFilter).isNotNull();
        BinaryRow sourceMin = serialize(targetPk, 1, 100);
        BinaryRow sourceMax = serialize(targetPk, 2, 1);
        assertThat(
                        reorderedFilter.test(
                                entry(0, 0L, sourceMin, sourceMax, Arrays.asList("a", "b"))))
                .isTrue();
        assertThat(reorderedFilter.test(entry(0, 0L, sourceMin, sourceMax, null))).isFalse();

        // Scenario 2: Clustered source file with clustering bounds [(1, 100), (2, 1)] copied into
        // ordinary non-clustered target PK (a, b) with writeCols materialized.
        TableSchema ordinaryTarget =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "a", DataTypes.INT().notNull()),
                                new DataField(1, "b", DataTypes.INT().notNull()),
                                new DataField(2, "x", DataTypes.INT()),
                                new DataField(3, "y", DataTypes.INT())),
                        Collections.emptyList(),
                        Arrays.asList("a", "b"));
        RowType ordinaryPk = ordinaryTarget.logicalTrimmedPrimaryKeysType();
        PredicateBuilder pbOrdinary = new PredicateBuilder(ordinaryPk);
        KeyTupleFilter ordinaryFilter =
                KeyTupleFilter.create(
                        PredicateBuilder.and(pbOrdinary.equal(0, 5), pbOrdinary.equal(1, 6)),
                        ordinaryTarget);
        assertThat(ordinaryFilter).isNotNull();
        assertThat(
                        ordinaryFilter.test(
                                entry(
                                        0,
                                        0L,
                                        sourceMin,
                                        sourceMax,
                                        Arrays.asList("a", "b", "x", "y"))))
                .isTrue();
        assertThat(ordinaryFilter.test(entry(0, 0L, sourceMin, sourceMax, null))).isFalse();
    }

    @Test
    public void testContradictoryPredicatesAreConservative() {
        TableSchema schema =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "k0", DataTypes.INT().notNull()),
                                new DataField(1, "k1", DataTypes.INT().notNull())),
                        Collections.emptyList(),
                        Arrays.asList("k0", "k1"));
        RowType pkType = schema.logicalTrimmedPrimaryKeysType();
        PredicateBuilder pb = new PredicateBuilder(pkType);

        // Inverted trailing range: k0 = 2 AND k1 > 10 AND k1 < 5.
        KeyTupleFilter invertedRange =
                KeyTupleFilter.create(
                        PredicateBuilder.and(
                                pb.equal(0, 2), pb.greaterThan(1, 10), pb.lessThan(1, 5)),
                        schema);
        assertThat(invertedRange).isNotNull();
        // Wide file conservatively passes both independent checks; narrow non-overlapping files are
        // still safely pruned.
        assertThat(
                        invertedRange.test(
                                entry(0, 0L, serialize(pkType, 1, 0), serialize(pkType, 3, 100))))
                .isTrue();
        assertThat(
                        invertedRange.test(
                                entry(0, 0L, serialize(pkType, 1, 0), serialize(pkType, 2, 10))))
                .isFalse();
        assertThat(
                        invertedRange.test(
                                entry(0, 0L, serialize(pkType, 2, 5), serialize(pkType, 3, 100))))
                .isFalse();

        // Conflicting equality predicates on k0: retains first equality conservatively without
        // throwing.
        KeyTupleFilter conflictingEq =
                KeyTupleFilter.create(
                        PredicateBuilder.and(pb.equal(0, 1), pb.equal(0, 2), pb.equal(1, 30)),
                        schema);
        assertThat(conflictingEq).isNotNull();
        assertThat(
                        conflictingEq.test(
                                entry(0, 0L, serialize(pkType, 1, 20), serialize(pkType, 1, 40))))
                .isTrue();
        assertThat(
                        conflictingEq.test(
                                entry(0, 0L, serialize(pkType, 2, 20), serialize(pkType, 2, 40))))
                .isFalse();
    }

    @Test
    public void testSafetyGuards() {
        TableSchema schema =
                schema(
                        5L,
                        Arrays.asList(
                                new DataField(0, "k0", DataTypes.INT()),
                                new DataField(1, "k1", DataTypes.BIGINT()),
                                new DataField(2, "k2", DataTypes.INT())),
                        Collections.emptyList(),
                        Arrays.asList("k0", "k1", "k2"));
        RowType pkType = schema.logicalTrimmedPrimaryKeysType();
        PredicateBuilder pb = new PredicateBuilder(pkType);

        // Two-column prefix on 3-column nullable PK: k0 = 2 AND k1 = 30.
        KeyTupleFilter filter =
                KeyTupleFilter.create(
                        PredicateBuilder.and(pb.equal(0, 2), pb.equal(1, 30L)), schema);
        assertThat(filter).isNotNull();

        BinaryRow outOfRangeMin = serialize(pkType, 1, 100L, 1);
        BinaryRow outOfRangeMax = serialize(pkType, 2, 10L, 9);

        // Baseline: valid entry on schemaId=5, bucket=0 IS pruned.
        assertThat(filter.test(entry(0, 5L, outOfRangeMin, outOfRangeMax))).isFalse();

        // Guard 1: negative buckets (POSTPONE_BUCKET = -2, -1) skip pruning.
        assertThat(filter.test(entry(BucketMode.POSTPONE_BUCKET, 5L, outOfRangeMin, outOfRangeMax)))
                .isTrue();
        assertThat(filter.test(entry(-1, 5L, outOfRangeMin, outOfRangeMax))).isTrue();

        // Guard 2: mismatched schemaId skips pruning.
        assertThat(filter.test(entry(0, 4L, outOfRangeMin, outOfRangeMax))).isTrue();

        // Guard 3: null entry / null minKey / null maxKey / empty / wrong arity / unbacked row.
        assertThat(filter.test(null)).isTrue();
        assertThat(filter.test(entry(0, 5L, null, outOfRangeMax))).isTrue();
        assertThat(filter.test(entry(0, 5L, outOfRangeMin, null))).isTrue();
        assertThat(filter.test(entry(0, 5L, BinaryRow.EMPTY_ROW, outOfRangeMax))).isTrue();
        assertThat(filter.test(entry(0, 5L, outOfRangeMin, BinaryRow.EMPTY_ROW))).isTrue();
        assertThat(filter.test(entry(0, 5L, BinaryRow.singleColumn(1), outOfRangeMax))).isTrue();
        assertThat(filter.test(entry(0, 5L, new BinaryRow(3), outOfRangeMax))).isTrue();

        // Guard 4: NULL in any compared prefix column (col 0 or col 1) skips pruning.
        assertThat(
                        filter.test(
                                entry(
                                        0,
                                        5L,
                                        serialize(pkType, null, 100L, 1),
                                        serialize(pkType, 2, 10L, 9))))
                .isTrue();
        assertThat(
                        filter.test(
                                entry(
                                        0,
                                        5L,
                                        serialize(pkType, 1, null, 1),
                                        serialize(pkType, 2, 10L, 9))))
                .isTrue();
        assertThat(
                        filter.test(
                                entry(
                                        0,
                                        5L,
                                        serialize(pkType, 1, 100L, 1),
                                        serialize(pkType, 2, null, 9))))
                .isTrue();

        // NULL strictly AFTER compared prefix (col 2, while effectivePrefixLength == 2) is safe.
        assertThat(
                        filter.test(
                                entry(
                                        0,
                                        5L,
                                        serialize(pkType, 1, 100L, null),
                                        serialize(pkType, 2, 10L, null))))
                .isFalse();
    }

    @Test
    public void testConcurrentFilterEvaluationIsThreadSafe() throws Exception {
        TableSchema schema =
                schema(
                        0L,
                        Arrays.asList(
                                new DataField(0, "k0", DataTypes.INT().notNull()),
                                new DataField(1, "k1", DataTypes.STRING().notNull()),
                                new DataField(2, "k2", DataTypes.DECIMAL(10, 2).notNull())),
                        Collections.emptyList(),
                        Arrays.asList("k0", "k1", "k2"));
        RowType pkType = schema.logicalTrimmedPrimaryKeysType();
        PredicateBuilder pb = new PredicateBuilder(pkType);

        Predicate predicate =
                PredicateBuilder.and(
                        pb.equal(0, 2),
                        pb.equal(1, BinaryString.fromString("mid")),
                        pb.greaterOrEqual(
                                2, Decimal.fromBigDecimal(new BigDecimal("25.00"), 10, 2)),
                        pb.lessThan(2, Decimal.fromBigDecimal(new BigDecimal("50.00"), 10, 2)));
        KeyTupleFilter filter = KeyTupleFilter.create(predicate, schema);
        assertThat(filter).isNotNull();

        List<ManifestEntry> entries =
                Arrays.asList(
                        entry(
                                0,
                                0L,
                                serialize(
                                        pkType,
                                        1,
                                        BinaryString.fromString("zzz"),
                                        Decimal.fromBigDecimal(new BigDecimal("99.99"), 10, 2)),
                                serialize(
                                        pkType,
                                        2,
                                        BinaryString.fromString("mid"),
                                        Decimal.fromBigDecimal(new BigDecimal("24.99"), 10, 2))),
                        entry(
                                0,
                                0L,
                                serialize(
                                        pkType,
                                        2,
                                        BinaryString.fromString("mid"),
                                        Decimal.fromBigDecimal(new BigDecimal("25.00"), 10, 2)),
                                serialize(
                                        pkType,
                                        2,
                                        BinaryString.fromString("mid"),
                                        Decimal.fromBigDecimal(new BigDecimal("49.99"), 10, 2))),
                        entry(
                                0,
                                0L,
                                serialize(
                                        pkType,
                                        2,
                                        BinaryString.fromString("mid"),
                                        Decimal.fromBigDecimal(new BigDecimal("50.00"), 10, 2)),
                                serialize(
                                        pkType,
                                        3,
                                        BinaryString.fromString("aaa"),
                                        Decimal.fromBigDecimal(new BigDecimal("1.00"), 10, 2))));
        boolean[] expected = new boolean[] {false, true, false};

        int threads = 8;
        int rounds = 2000;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                tasks.add(
                        () -> {
                            for (int r = 0; r < rounds; r++) {
                                for (int i = 0; i < entries.size(); i++) {
                                    assertThat(filter.test(entries.get(i))).isEqualTo(expected[i]);
                                }
                            }
                            return null;
                        });
            }
            for (Future<Void> future : executor.invokeAll(tasks)) {
                future.get();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    private static TableSchema schema(
            long id, List<DataField> fields, List<String> partitionKeys, List<String> primaryKeys) {
        return new TableSchema(
                id,
                fields,
                fields.size(),
                partitionKeys,
                primaryKeys,
                Collections.emptyMap(),
                null);
    }

    private static BinaryRow serialize(RowType rowType, Object... values) {
        return new InternalRowSerializer(rowType).toBinaryRow(GenericRow.of(values)).copy();
    }

    private static ManifestEntry entry(
            int bucket, long schemaId, BinaryRow minKey, BinaryRow maxKey) {
        return entry(bucket, schemaId, minKey, maxKey, null);
    }

    private static ManifestEntry entry(
            int bucket, long schemaId, BinaryRow minKey, BinaryRow maxKey, List<String> writeCols) {
        DataFileMeta meta =
                DataFileMeta.create(
                        "data-test.parquet",
                        1024L,
                        10L,
                        minKey,
                        maxKey,
                        EMPTY_STATS,
                        EMPTY_STATS,
                        0L,
                        9L,
                        schemaId,
                        1,
                        Collections.emptyList(),
                        0L,
                        null,
                        null,
                        null,
                        null,
                        null,
                        writeCols);
        return ManifestEntry.create(FileKind.ADD, BinaryRow.EMPTY_ROW, bucket, 1, meta);
    }
}
