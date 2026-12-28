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

package org.apache.paimon.flink.action;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Map;

/** Create tag action for Flink. */
public class CreateTagAction extends TableActionBase implements LocalAction {

    private final String tagName;
    private final @Nullable Long snapshotId;
    private final @Nullable Duration timeRetained;

    public CreateTagAction(
            String databaseName,
            String tableName,
            Map<String, String> catalogConfig,
            String tagName,
            @Nullable Long snapshotId,
            @Nullable Duration timeRetained) {
        super(databaseName, tableName, catalogConfig);
        this.tagName = tagName;
        this.timeRetained = timeRetained;
        this.snapshotId = snapshotId;
    }

    @Override
    public void executeLocally() {
        if (timeRetained == null) {
            if (snapshotId == null) {
                table.createTag(tagName);
            } else {
                table.createTag(tagName, snapshotId);
            }
        } else if (snapshotId == null) {
            table.createTag(tagName, timeRetained);
        } else {
            table.createTag(tagName, snapshotId, timeRetained);
        }
    }
}
