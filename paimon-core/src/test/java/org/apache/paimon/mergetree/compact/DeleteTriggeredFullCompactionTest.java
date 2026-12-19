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

package org.apache.paimon.mergetree.compact;

import org.apache.paimon.compact.CompactUnit;
import org.apache.paimon.mergetree.LevelSortedRun;
import org.apache.paimon.mergetree.SortedRun;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static org.apache.paimon.io.DataFileTestUtils.newFile;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link DeleteTriggeredFullCompaction}. */
public class DeleteTriggeredFullCompactionTest {

    // always picks the two newest runs, like a normal compaction skipping the older data
    private final CompactStrategy pickNewestTwo =
            (numLevels, runs) -> Optional.of(CompactUnit.fromLevelRuns(1, runs.subList(0, 2)));

    @Test
    public void testNoDelete() {
        List<LevelSortedRun> runs = Arrays.asList(run(0, 0L), run(0, 0L), run(2, 0L));
        Optional<CompactUnit> unit = new DeleteTriggeredFullCompaction(pickNewestTwo).pick(3, runs);

        assertThat(unit).isPresent();
        assertThat(unit.get().outputLevel()).isEqualTo(1);
        assertThat(unit.get().files()).hasSize(2);
    }

    @Test
    public void testDeleteUpgradesToFullCompaction() {
        for (Long deleteRowCount : new Long[] {1L, null}) {
            List<LevelSortedRun> runs =
                    Arrays.asList(run(0, 0L), run(0, deleteRowCount), run(2, 0L));
            Optional<CompactUnit> unit =
                    new DeleteTriggeredFullCompaction(pickNewestTwo).pick(3, runs);

            assertThat(unit).isPresent();
            assertThat(unit.get().outputLevel()).isEqualTo(2);
            assertThat(unit.get().files()).hasSize(3);
        }
    }

    @Test
    public void testDeleteOutsidePickedRuns() {
        List<LevelSortedRun> runs = Arrays.asList(run(0, 0L), run(0, 0L), run(2, 1L));
        Optional<CompactUnit> unit = new DeleteTriggeredFullCompaction(pickNewestTwo).pick(3, runs);

        assertThat(unit).isPresent();
        assertThat(unit.get().outputLevel()).isEqualTo(1);
        assertThat(unit.get().files()).hasSize(2);
    }

    @Test
    public void testNothingPicked() {
        assertThat(
                        new DeleteTriggeredFullCompaction((numLevels, runs) -> Optional.empty())
                                .pick(3, Arrays.asList(run(0, 1L), run(2, 0L))))
                .isEmpty();
    }

    private LevelSortedRun run(int level, Long deleteRowCount) {
        return new LevelSortedRun(
                level, SortedRun.fromSingle(newFile("", level, 0, 9, 10, deleteRowCount)));
    }
}
