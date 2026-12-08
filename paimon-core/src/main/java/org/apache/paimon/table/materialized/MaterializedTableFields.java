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

package org.apache.paimon.table.materialized;

import org.apache.paimon.annotation.Experimental;

/** Names of physical columns reserved for internal materialized view refresh data. */
@Experimental
public final class MaterializedTableFields {

    public static final String INTERNAL_COLUMN_PREFIX = "_paimon_mv_";
    public static final String SOURCE_ROW_ID = INTERNAL_COLUMN_PREFIX + "source_row_id";
    public static final String AGGREGATE_STATE_PREFIX = INTERNAL_COLUMN_PREFIX + "state_";
    public static final String DISTINCT_MEMBER_COUNT = INTERNAL_COLUMN_PREFIX + "member_count";

    private MaterializedTableFields() {}

    public static boolean isInternalColumn(String name) {
        return name.regionMatches(
                true, 0, INTERNAL_COLUMN_PREFIX, 0, INTERNAL_COLUMN_PREFIX.length());
    }
}
