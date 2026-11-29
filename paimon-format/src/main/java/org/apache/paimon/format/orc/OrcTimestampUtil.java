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

package org.apache.paimon.format.orc;

import org.apache.paimon.data.Timestamp;

/**
 * Converts a TIMESTAMP without time zone to the values ORC stores.
 *
 * <p>{@link java.sql.Timestamp#valueOf(java.time.LocalDateTime)} interprets the wall clock in the
 * JVM default zone and the hybrid Julian/Gregorian calendar. A local time that falls in a DST gap
 * is moved forward, and a date before 1582-10-15 disagrees with the proleptic calendar used by
 * {@link Timestamp}. Callers pass the proleptic epoch millis of the wall clock instead, and write
 * and read the ORC file as UTC so the default zone is not applied again.
 */
public final class OrcTimestampUtil {

    private OrcTimestampUtil() {}

    /**
     * A {@link java.sql.Timestamp} whose epoch millis are the proleptic wall clock. Unlike {@code
     * Timestamp.valueOf(LocalDateTime)}, this does not consult the default zone or the Julian
     * cutover.
     */
    public static java.sql.Timestamp toSqlTimestamp(Timestamp timestamp) {
        java.sql.Timestamp sqlTimestamp = new java.sql.Timestamp(timestamp.getMillisecond());
        // nanoOfMillisecond is in [0, 999_999], so adding it stays inside the same second.
        sqlTimestamp.setNanos(sqlTimestamp.getNanos() + timestamp.getNanoOfMillisecond());
        return sqlTimestamp;
    }

    /** Inverse of {@link #toSqlTimestamp(Timestamp)} after ORC has restored the epoch millis. */
    public static Timestamp fromEpochMillis(long epochMillis, int nanos) {
        return Timestamp.fromEpochMillis(epochMillis, nanos % 1_000_000);
    }
}
