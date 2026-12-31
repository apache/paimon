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

package org.apache.paimon.flink.sink;

import org.apache.paimon.flink.PaimonDataStreamSinkProvider;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FormatTable;

import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.abilities.SupportsOverwrite;
import org.apache.flink.table.connector.sink.abilities.SupportsPartitioning;
import org.apache.flink.table.factories.DynamicTableFactory;

import java.util.HashMap;
import java.util.Map;

import static org.apache.paimon.flink.FlinkConnectorOptions.SINK_CHANGELOG_AS_APPEND;

/** Table sink for format tables. */
public abstract class FlinkFormatTableSinkBase
        implements DynamicTableSink, SupportsOverwrite, SupportsPartitioning {

    protected final ObjectIdentifier tableIdentifier;
    protected final FormatTable table;
    protected final DynamicTableFactory.Context context;
    protected Map<String, String> staticPartitions = new HashMap<>();
    protected boolean overwrite = false;

    public FlinkFormatTableSinkBase(
            ObjectIdentifier tableIdentifier,
            FormatTable table,
            DynamicTableFactory.Context context) {
        // Batch planning can skip changelog negotiation, so validate when the sink is created.
        if (Options.fromMap(table.options()).get(SINK_CHANGELOG_AS_APPEND)) {
            throw new ValidationException(
                    "sink.changelog-as-append is not supported for format tables.");
        }
        this.tableIdentifier = tableIdentifier;
        this.table = table;
        this.context = context;
    }

    @Override
    public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
        throw new UnsupportedOperationException("Format Table doesn't support changelog mode.");
    }

    @Override
    public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
        if (overwrite && !context.isBounded()) {
            // An overwrite replaces its target once the input ends, which an unbounded input
            // never does.
            throw new UnsupportedOperationException(
                    "Paimon doesn't support streaming INSERT OVERWRITE.");
        }
        return new PaimonDataStreamSinkProvider(
                (dataStream) ->
                        new FlinkFormatTableDataStreamSink(table, overwrite, staticPartitions)
                                .sinkFrom(dataStream),
                tableIdentifier.asSummaryString(),
                table);
    }

    @Override
    public DynamicTableSink copy() {
        FlinkFormatTableSink copied = new FlinkFormatTableSink(tableIdentifier, table, context);
        copied.staticPartitions = new HashMap<>(staticPartitions);
        copied.overwrite = overwrite;
        return copied;
    }

    @Override
    public String asSummaryString() {
        return "PaimonFormatTableSink";
    }

    @Override
    public void applyStaticPartition(Map<String, String> partition) {
        table.partitionKeys()
                .forEach(
                        partitionKey -> {
                            if (partition.containsKey(partitionKey)) {
                                this.staticPartitions.put(
                                        partitionKey, partition.get(partitionKey));
                            }
                        });
    }

    @Override
    public void applyOverwrite(boolean overwrite) {
        this.overwrite = overwrite;
    }
}
