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

package org.apache.paimon.utils;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.statistics.CountsSimpleColStatsCollector;
import org.apache.paimon.statistics.FullSimpleColStatsCollector;
import org.apache.paimon.statistics.NoneSimpleColStatsCollector;
import org.apache.paimon.statistics.SimpleColStatsCollector;
import org.apache.paimon.statistics.TruncateSimpleColStatsCollector;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.VarCharType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link StatsCollectorFactories}. */
public class StatsCollectorFactoriesTest {
    @Test
    public void testFieldStats() {
        RowType type =
                new RowType(
                        Arrays.asList(
                                new DataField(0, "a", new VarCharType(), "Someone's desc."),
                                new DataField(1, "b", new TimestampType()),
                                new DataField(2, "c", new CharType())));

        Options options = new Options();
        options.set(
                CoreOptions.FIELDS_PREFIX + ".b." + CoreOptions.STATS_MODE_SUFFIX, "truncate(12)");
        options.set(CoreOptions.FIELDS_PREFIX + ".c." + CoreOptions.STATS_MODE_SUFFIX, "full");

        SimpleColStatsCollector.Factory[] statsFactories =
                StatsCollectorFactories.createStatsFactories(
                        "truncate(16)", new CoreOptions(options), type.getFieldNames());
        SimpleColStatsCollector[] stats = SimpleColStatsCollector.create(statsFactories);
        assertThat(stats.length).isEqualTo(3);
        assertThat(((TruncateSimpleColStatsCollector) stats[0]).getLength()).isEqualTo(16);
        assertThat(((TruncateSimpleColStatsCollector) stats[1]).getLength()).isEqualTo(12);
        assertThat(stats[2] instanceof FullSimpleColStatsCollector).isTrue();
    }

    @Test
    public void testPrefixStats() {
        RowType type =
                new RowType(
                        Arrays.asList(
                                new DataField(0, "a", new VarCharType(), "Someone's desc."),
                                new DataField(1, "b", new TimestampType()),
                                new DataField(2, "c", new CharType())));

        Options options = new Options();
        options.set(CoreOptions.METADATA_STATS_KEEP_FIRST_N_COLUMNS, 1);
        options.set(CoreOptions.FIELDS_PREFIX + ".c." + CoreOptions.STATS_MODE_SUFFIX, "full");

        SimpleColStatsCollector.Factory[] statsFactories =
                StatsCollectorFactories.createStatsFactories(
                        "truncate(16)", new CoreOptions(options), type.getFieldNames());
        SimpleColStatsCollector[] stats = SimpleColStatsCollector.create(statsFactories);
        assertThat(stats.length).isEqualTo(3);
        assertThat(((TruncateSimpleColStatsCollector) stats[0]).getLength()).isEqualTo(16);
        assertThat(stats[1] instanceof NoneSimpleColStatsCollector).isTrue();
        assertThat(stats[2] instanceof FullSimpleColStatsCollector).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testStatsColumns(boolean avro) {
        Options options = new Options();
        options.set(CoreOptions.METADATA_STATS_COLUMNS, " c, d , e ");
        options.set(CoreOptions.METADATA_STATS_KEEP_FIRST_N_COLUMNS, 1);
        options.set("fields.b.stats-mode", "full");
        options.set("fields.c.stats-mode", "full");
        options.set("fields.e.stats-mode", "none");
        List<String> fields = Arrays.asList("a", "b", "c", "d", "e");

        SimpleColStatsCollector[] stats = createCollectors(avro, "counts", options, fields);
        assertThat(stats[0]).isInstanceOf(NoneSimpleColStatsCollector.class);
        assertThat(stats[1]).isInstanceOf(NoneSimpleColStatsCollector.class);
        assertThat(stats[2]).isInstanceOf(FullSimpleColStatsCollector.class);
        assertThat(stats[3]).isInstanceOf(CountsSimpleColStatsCollector.class);
        assertThat(stats[4]).isInstanceOf(NoneSimpleColStatsCollector.class);

        stats = createCollectors(avro, "none", options, fields);
        assertThat(stats[2]).isInstanceOf(FullSimpleColStatsCollector.class);
        assertThat(stats[3]).isInstanceOf(NoneSimpleColStatsCollector.class);

        options.set(CoreOptions.METADATA_STATS_COLUMNS, " ");
        stats = createCollectors(avro, "counts", options, fields);
        assertThat(stats[0]).isInstanceOf(CountsSimpleColStatsCollector.class);
        assertThat(stats[1]).isInstanceOf(FullSimpleColStatsCollector.class);
        assertThat(stats[3]).isInstanceOf(NoneSimpleColStatsCollector.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testStatsColumnsKeepsRequiredColumns(boolean avro) {
        Options options = new Options();
        options.set(CoreOptions.METADATA_STATS_COLUMNS, "score");
        options.set(CoreOptions.METADATA_STATS_KEEP_FIRST_N_COLUMNS, 1);
        options.set(CoreOptions.RECORD_LEVEL_EXPIRE_TIME, Duration.ofHours(1));
        options.set(CoreOptions.RECORD_LEVEL_TIME_FIELD, "event_time");
        List<String> fields =
                Arrays.asList(
                        "id", "event_time", SpecialFields.SEQUENCE_NUMBER.name(), "score", "other");
        List<String> keyNames = Collections.singletonList(SpecialFields.KEY_FIELD_PREFIX + "id");
        CoreOptions coreOptions = new CoreOptions(options);
        SimpleColStatsCollector[] stats =
                SimpleColStatsCollector.create(
                        avro
                                ? StatsCollectorFactories.createStatsFactoriesForAvro(
                                        "truncate(16)", coreOptions, fields, keyNames)
                                : StatsCollectorFactories.createStatsFactories(
                                        "truncate(16)", coreOptions, fields, keyNames));
        for (int i = 0; i < 4; i++) {
            assertThat(stats[i]).isInstanceOf(TruncateSimpleColStatsCollector.class);
        }
        assertThat(stats[4]).isInstanceOf(NoneSimpleColStatsCollector.class);
    }

    private SimpleColStatsCollector[] createCollectors(
            boolean avro, String statsMode, Options options, List<String> fields) {
        CoreOptions coreOptions = new CoreOptions(options);
        return SimpleColStatsCollector.create(
                avro
                        ? StatsCollectorFactories.createStatsFactoriesForAvro(
                                statsMode, coreOptions, fields, Collections.emptyList())
                        : StatsCollectorFactories.createStatsFactories(
                                statsMode, coreOptions, fields));
    }
}
