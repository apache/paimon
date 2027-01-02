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

package org.apache.paimon.flink.utils;

import org.apache.flink.table.catalog.CatalogMaterializedTable;
import org.apache.flink.table.catalog.IntervalFreshness;
import org.apache.flink.table.catalog.TableChange;

import javax.annotation.Nullable;

/**
 * Utility methods about Flink {@link CatalogMaterializedTable} to resolve compatibility issues.
 * This copy is for Flink versions before 2.3.
 */
public class MaterializedTableUtils {

    public static String freshnessTimeUnit(IntervalFreshness freshness) {
        return freshness.getTimeUnit().name();
    }

    public static IntervalFreshness intervalFreshness(String interval, String timeUnit) {
        return IntervalFreshness.of(interval, IntervalFreshness.TimeUnit.valueOf(timeUnit));
    }

    /** Flink has CREATE OR ALTER MATERIALIZED TABLE since 2.3. */
    public static boolean supportsCreateOrAlter() {
        return false;
    }

    /** Before Flink 2.3 a materialized table has one query, the original query is not used. */
    public static CatalogMaterializedTable.Builder definitionQuery(
            CatalogMaterializedTable.Builder builder,
            String definitionQuery,
            @Nullable String originalQuery) {
        return builder.definitionQuery(definitionQuery);
    }

    @Nullable
    public static String originalQuery(CatalogMaterializedTable table) {
        return null;
    }

    /** Not used before Flink 2.3, where a query change stays unsupported. */
    @Nullable
    public static String originalQuery(TableChange change) {
        return null;
    }

    /** Not used before Flink 2.3, where a query change stays unsupported. */
    @Nullable
    public static String definitionQuery(TableChange change) {
        return null;
    }
}
