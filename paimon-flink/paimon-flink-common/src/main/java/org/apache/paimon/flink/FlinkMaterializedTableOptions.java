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

package org.apache.paimon.flink;

import org.apache.paimon.annotation.Documentation.ExcludeFromDocumentation;
import org.apache.paimon.options.ConfigOption;

import org.apache.flink.table.catalog.CatalogMaterializedTable.LogicalRefreshMode;
import org.apache.flink.table.catalog.CatalogMaterializedTable.RefreshMode;
import org.apache.flink.table.catalog.CatalogMaterializedTable.RefreshStatus;
import org.apache.flink.table.catalog.IntervalFreshness.TimeUnit;

import static org.apache.paimon.catalog.CatalogUtils.MATERIALIZED_TABLE_INTERVAL_FRESHNESS_KEY;
import static org.apache.paimon.options.ConfigOptions.key;

/** Flink materialized table freshness and refresh metadata. */
public final class FlinkMaterializedTableOptions {

    private FlinkMaterializedTableOptions() {}

    @ExcludeFromDocumentation("Only used internally to support materialized table")
    public static final ConfigOption<String> MATERIALIZED_TABLE_INTERVAL_FRESHNESS =
            key(MATERIALIZED_TABLE_INTERVAL_FRESHNESS_KEY)
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "the freshness interval of materialized table which is used to determine the physical refresh mode.");

    @ExcludeFromDocumentation("Only used internally to support materialized table")
    public static final ConfigOption<TimeUnit> MATERIALIZED_TABLE_INTERVAL_FRESHNESS_TIME_UNIT =
            key(MATERIALIZED_TABLE_INTERVAL_FRESHNESS_KEY + ".time-unit")
                    .enumType(TimeUnit.class)
                    .noDefaultValue()
                    .withDescription("The time unit of freshness interval.");

    @ExcludeFromDocumentation("Only used internally to support materialized table")
    public static final ConfigOption<LogicalRefreshMode> MATERIALIZED_TABLE_LOGICAL_REFRESH_MODE =
            key("materialized-table.logical-refresh-mode")
                    .enumType(LogicalRefreshMode.class)
                    .noDefaultValue()
                    .withDescription("the logical refresh mode of materialized table.");

    @ExcludeFromDocumentation("Only used internally to support materialized table")
    public static final ConfigOption<RefreshMode> MATERIALIZED_TABLE_REFRESH_MODE =
            key("materialized-table.refresh-mode")
                    .enumType(RefreshMode.class)
                    .noDefaultValue()
                    .withDescription("the physical refresh mode of materialized table.");

    @ExcludeFromDocumentation("Only used internally to support materialized table")
    public static final ConfigOption<RefreshStatus> MATERIALIZED_TABLE_REFRESH_STATUS =
            key("materialized-table.refresh-status")
                    .enumType(RefreshStatus.class)
                    .noDefaultValue()
                    .withDescription("the refresh status of materialized table.");

    @ExcludeFromDocumentation("Only used internally to support materialized table")
    public static final ConfigOption<String> MATERIALIZED_TABLE_REFRESH_HANDLER_DESCRIPTION =
            key("materialized-table.refresh-handler-description")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The summary description of materialized table's refresh handler");

    @ExcludeFromDocumentation("Only used internally to support materialized table")
    public static final ConfigOption<String> MATERIALIZED_TABLE_REFRESH_HANDLER_BYTES =
            key("materialized-table.refresh-handler-bytes")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The serialized refresh handler of materialized table.");
}
