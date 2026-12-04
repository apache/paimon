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

import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DateColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ListColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.MapColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.StructColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;

/**
 * Converts a TIMESTAMP without time zone to the values ORC stores.
 *
 * <p>{@link java.sql.Timestamp#valueOf(java.time.LocalDateTime)} interprets the wall clock in the
 * JVM default zone and the hybrid Julian/Gregorian calendar. A local time that falls in a DST gap
 * is moved forward, and a date before 1582-10-15 disagrees with the proleptic calendar used by
 * {@link Timestamp}. Callers pass the proleptic epoch millis of the wall clock instead, and write
 * and read the ORC file as UTC so the default zone is not applied again.
 *
 * <p>ORC 1.9.8 stores {@code vec.time / 1000} with division toward zero. A fractional timestamp in
 * the second before the epoch has {@code getTime() == -1}, and that division yields zero. The
 * writer therefore stores the floored second in {@code vec.time} and the fraction in {@code
 * vec.nanos}. ORC then subtracts one second while rebuilding a negative value that still has
 * fractional nanos; {@link #restoreWallClockMillis(long, int)} adds that second back.
 */
public final class OrcTimestampUtil {

    private OrcTimestampUtil() {}

    /**
     * Store the proleptic wall clock so ORC keeps the negative second. The vector is marked UTC and
     * proleptic; the file footer must say the same calendar or a stock ORC reader will convert the
     * millis again.
     */
    public static void writeWallClock(
            TimestampColumnVector vector, int rowId, Timestamp timestamp) {
        long millis = timestamp.getMillisecond();
        int nanoOfMillisecond = timestamp.getNanoOfMillisecond();
        long seconds = Math.floorDiv(millis, 1000L);
        int nanos = (int) (Math.floorMod(millis, 1000L) * 1_000_000L + nanoOfMillisecond);
        vector.time[rowId] = seconds * 1000L;
        vector.nanos[rowId] = nanos;
        vector.setIsUTC(true);
        vector.setUsingProlepticCalendar(true);
    }

    /**
     * Mark date and timestamp vectors proleptic without converting their values. The writer is
     * opened with the proleptic calendar, and a flag mismatch would shift days and timestamps
     * before 1582-10-15.
     */
    public static void markProleptic(VectorizedRowBatch batch) {
        for (int i = 0; i < batch.numCols; i++) {
            markProleptic(batch.cols[i]);
        }
    }

    private static void markProleptic(ColumnVector vector) {
        if (vector instanceof TimestampColumnVector) {
            ((TimestampColumnVector) vector).setUsingProlepticCalendar(true);
        } else if (vector instanceof DateColumnVector) {
            ((DateColumnVector) vector).setUsingProlepticCalendar(true);
        } else if (vector instanceof StructColumnVector) {
            StructColumnVector struct = (StructColumnVector) vector;
            for (int i = 0; i < struct.fields.length; i++) {
                markProleptic(struct.fields[i]);
            }
        } else if (vector instanceof ListColumnVector) {
            markProleptic(((ListColumnVector) vector).child);
        } else if (vector instanceof MapColumnVector) {
            MapColumnVector map = (MapColumnVector) vector;
            markProleptic(map.keys);
            markProleptic(map.values);
        }
    }

    /**
     * A {@link java.sql.Timestamp} whose epoch millis are the proleptic wall clock. Unlike {@code
     * Timestamp.valueOf(LocalDateTime)}, this does not consult the default zone or the Julian
     * cutover. ORC column statistics for a negative fractional timestamp use {@link
     * #toStatisticsTimestamp(Timestamp)} instead.
     */
    public static java.sql.Timestamp toSqlTimestamp(Timestamp timestamp) {
        java.sql.Timestamp sqlTimestamp = new java.sql.Timestamp(timestamp.getMillisecond());
        // nanoOfMillisecond is in [0, 999_999], so adding it stays inside the same second.
        sqlTimestamp.setNanos(sqlTimestamp.getNanos() + timestamp.getNanoOfMillisecond());
        return sqlTimestamp;
    }

    /**
     * The timestamp ORC records in column statistics after {@link #writeWallClock}. For a negative
     * value with fractional nanos, ORC subtracts one second from the floored millis.
     */
    public static java.sql.Timestamp toStatisticsTimestamp(Timestamp timestamp) {
        long millis = timestamp.getMillisecond();
        int nanoOfMillisecond = timestamp.getNanoOfMillisecond();
        int vecNanos = (int) (Math.floorMod(millis, 1000L) * 1_000_000L + nanoOfMillisecond);
        long stored = millis;
        if (millis < 0 && vecNanos > 999_999) {
            stored -= 1000L;
        }
        java.sql.Timestamp sqlTimestamp = new java.sql.Timestamp(stored);
        sqlTimestamp.setNanos(sqlTimestamp.getNanos() + nanoOfMillisecond);
        return sqlTimestamp;
    }

    /**
     * Undo the extra second ORC subtracts when it rebuilds a negative timestamp that has fractional
     * nanos. Files written before the proleptic footer must not use this: their statistics already
     * round-trip.
     */
    public static long restoreWallClockMillis(long orcMillis, int nanos) {
        if (orcMillis < 0 && nanos > 999_999) {
            return orcMillis + 1000L;
        }
        return orcMillis;
    }

    /** Inverse of {@link #toSqlTimestamp(Timestamp)} after ORC has restored the epoch millis. */
    public static Timestamp fromEpochMillis(long epochMillis, int nanos) {
        return Timestamp.fromEpochMillis(epochMillis, nanos % 1_000_000);
    }
}
