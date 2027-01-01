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

package org.apache.paimon.flink.action.cdc.pulsar;

import org.apache.paimon.flink.action.cdc.SyncDatabaseActionBase;
import org.apache.paimon.flink.action.cdc.SyncJobHandler;
import org.apache.paimon.flink.action.cdc.watermark.CdcTimestampExtractor;
import org.apache.paimon.flink.action.cdc.watermark.MessageQueueCdcTimestampExtractor;

import java.util.Map;

/** Synchronize database from Pulsar. */
public class PulsarSyncDatabaseAction extends SyncDatabaseActionBase {

    public PulsarSyncDatabaseAction(
            String database, Map<String, String> catalogConfig, Map<String, String> pulsarConfig) {
        super(database, catalogConfig, pulsarConfig, SyncJobHandler.SourceType.PULSAR);
    }

    @Override
    protected CdcTimestampExtractor createCdcTimestampExtractor() {
        return new MessageQueueCdcTimestampExtractor();
    }

    @Override
    protected boolean requirePrimaryKeys() {
        return false;
    }

    @Override
    protected boolean supportsDeferredComputedColumns() {
        // The records of a Pulsar topic carry the fields of their table, so a computed column can
        // reference a source field once the first record of the table arrives.
        return true;
    }
}
