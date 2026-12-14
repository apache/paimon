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
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.mergetree.LevelSortedRun;

import java.util.List;
import java.util.Optional;

/**
 * A {@link CompactStrategy} which upgrades a compaction whose input contains -D records to a full
 * compaction, so that a -D record is never merged with newer records without all older data of the
 * same key.
 */
public class DeleteTriggeredFullCompaction implements CompactStrategy {

    private final CompactStrategy strategy;

    public DeleteTriggeredFullCompaction(CompactStrategy strategy) {
        this.strategy = strategy;
    }

    @Override
    public Optional<CompactUnit> pick(int numLevels, List<LevelSortedRun> runs) {
        return strategy.pick(numLevels, runs)
                .map(
                        unit -> {
                            if (unit.files().stream().noneMatch(this::mayContainDelete)) {
                                return unit;
                            }
                            if (LOG.isDebugEnabled()) {
                                LOG.debug(
                                        "Upgrade to full compaction because the input contains -D records.");
                            }
                            return CompactUnit.fromLevelRuns(numLevels - 1, runs);
                        });
    }

    private boolean mayContainDelete(DataFileMeta file) {
        // null for files written by old versions, which may contain -D records
        return file.deleteRowCount().map(count -> count > 0).orElse(true);
    }
}
