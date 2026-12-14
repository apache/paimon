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
import org.apache.orc.ColumnStatistics;
import org.apache.orc.TimestampColumnStatistics;
import org.apache.orc.TypeDescription;

import java.nio.charset.StandardCharsets;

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
 * the second before the epoch has {@code getTime() == -1}, and that division yields zero.
 * Timestamps are written with the same {@link java.sql.Timestamp} encoding stock ORC uses so
 * existing readers round-trip. On read, ORC may subtract one second and add {@code 10^9} to {@code
 * vec.nanos}; {@link #restoreWallClockMillis(long, int)} undoes only that decode path.
 *
 * <p>Stock encoding maps {@code 1970-01-01 00:00:00.999} and {@code 1969-12-31 23:59:59.999999999}
 * to the same {@code (vec.time, vec.nanos)} pair. Files that record {@link
 * #SHIFTED_NEGATIVE_TIMESTAMP_WRITE_KEY} shift negative wall clocks on write so the pair is unique;
 * older files keep the stock layout and rely on legacy decode heuristics.
 */
public final class OrcTimestampUtil {

    /** ORC user metadata written by {@link org.apache.paimon.format.orc.writer.OrcBulkWriter}. */
    public static final String SHIFTED_NEGATIVE_TIMESTAMP_WRITE_KEY =
            "paimon.orc.timestamp-shifted-negative-write";

    public static final byte[] SHIFTED_NEGATIVE_TIMESTAMP_WRITE_VALUE =
            "true".getBytes(StandardCharsets.UTF_8);

    private static final int NANOS_PER_SECOND = 1_000_000_000;

    private OrcTimestampUtil() {}

    /**
     * Shifted-negative files that touch the epoch second can store values in mixed statistics and
     * wall-clock space, so ORC SearchArgument comparisons are not trustworthy.
     */
    public static boolean orcSearchArgumentUnsafeForShiftedNegativeEpoch(
            org.apache.orc.Reader reader) {
        if (!isShiftedNegativeTimestampWrite(reader)) {
            return false;
        }
        ColumnStatistics[] columnStatistics = reader.getStatistics();
        for (TypeDescription child : reader.getSchema().getChildren()) {
            if (child.getCategory() != TypeDescription.Category.TIMESTAMP) {
                continue;
            }
            ColumnStatistics stats = columnStatistics[child.getId()];
            if (!(stats instanceof TimestampColumnStatistics)) {
                continue;
            }
            TimestampColumnStatistics timestampStats = (TimestampColumnStatistics) stats;
            if (timestampStats.getNumberOfValues() > 0
                    && timestampStats.getMinimumUTC().getTime() < 1000L) {
                return true;
            }
        }
        return false;
    }

    public static boolean isShiftedNegativeTimestampWrite(org.apache.orc.Reader reader) {
        if (!reader.getMetadataKeys().contains(SHIFTED_NEGATIVE_TIMESTAMP_WRITE_KEY)) {
            return false;
        }
        java.nio.ByteBuffer value = reader.getMetadataValue(SHIFTED_NEGATIVE_TIMESTAMP_WRITE_KEY);
        if (value == null || !value.hasRemaining()) {
            return false;
        }
        java.nio.ByteBuffer copy = value.duplicate();
        byte[] bytes = new byte[copy.remaining()];
        copy.get(bytes);
        return java.util.Arrays.equals(bytes, SHIFTED_NEGATIVE_TIMESTAMP_WRITE_VALUE);
    }

    /**
     * Store the proleptic wall clock using stock ORC timestamp encoding. The vector is marked UTC
     * and proleptic; the file footer must say the same calendar or a stock ORC reader will convert
     * the millis again.
     */
    public static void writeWallClock(
            TimestampColumnVector vector, int rowId, Timestamp timestamp) {
        vector.set(rowId, toWriteSqlTimestamp(timestamp));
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
     * The timestamp ORC records in column statistics for a proleptic wall clock. For a negative
     * value with fractional nanos, ORC subtracts one second from the logical millis.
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
     * The {@link java.sql.Timestamp} stored in the vector for a wall clock. Negative timestamps
     * that collide with a later stock ORC decode path use the shifted statistics representation.
     */
    public static java.sql.Timestamp toWriteSqlTimestamp(Timestamp timestamp) {
        if (hasStatisticsRepresentationShift(timestamp)) {
            return toStatisticsTimestamp(timestamp);
        }
        return toSqlTimestamp(timestamp);
    }

    /**
     * True when ORC column statistics for the logical timestamp use a shifted second. Pushdown and
     * manifest bounds must not mix that representation with the wall-clock literal.
     */
    public static boolean hasStatisticsRepresentationShift(Timestamp timestamp) {
        return toSqlTimestamp(timestamp).compareTo(toStatisticsTimestamp(timestamp)) != 0;
    }

    /**
     * Undo the extra second ORC subtracts on decode for a negative timestamp that has fractional
     * nanos ({@code nanos >= 10^9} after ORC adds a second). Hybrid-calendar files and timestamps
     * stock ORC already decodes correctly must not use this.
     */
    public static long restoreWallClockMillis(long orcMillis, int nanos) {
        if (orcMillis < 0 && nanos >= NANOS_PER_SECOND) {
            return orcMillis + 1000L;
        }
        // Toward-zero division stores the last fractional second before the epoch as epoch-second
        // 0.
        // Stock ORC decodes that case in asScratchTimestamp; raw vec.time stays at 0.
        if (orcMillis == 0 && nanos > 999_999) {
            return -1000L;
        }
        return orcMillis;
    }

    /** Inverse of {@link #toSqlTimestamp(Timestamp)} after ORC has restored the epoch millis. */
    public static Timestamp fromEpochMillis(long epochMillis, int nanos) {
        return Timestamp.fromEpochMillis(epochMillis, nanos % 1_000_000);
    }

    /**
     * Decode a timestamp stripe through the same long encoding {@link
     * org.apache.paimon.format.orc.reader.OrcLegacyTimestampColumnVector} uses.
     */
    public static Timestamp fromLegacyLongEncoding(long timeInNanoSec) {
        java.sql.Timestamp sql = legacySqlTimestamp(timeInNanoSec);
        return fromOrcVector(sql.getTime(), sql.getNanos(), false);
    }

    public static Timestamp fromHiveOrcTimestamp(long orcMillis, int orcNanos) {
        return fromLegacyLongEncoding(orcMillis * 1_000_000L + (orcNanos % 1_000_000));
    }

    private static java.sql.Timestamp legacySqlTimestamp(long timeInNanoSec) {
        long integralSecInMillis = (timeInNanoSec / 1_000_000_000L) * 1000L;
        long nanos = timeInNanoSec % 1_000_000_000L;
        if (nanos < 0) {
            nanos = 1_000_000_000L + nanos;
            integralSecInMillis = ((timeInNanoSec / 1_000_000_000L) - 1) * 1000L;
        }
        java.sql.Timestamp res = new java.sql.Timestamp(0);
        res.setTime(integralSecInMillis);
        res.setNanos((int) nanos);
        return res;
    }

    public static Timestamp fromOrcVector(long orcMillis, int orcNanos) {
        return fromOrcVector(orcMillis, orcNanos, false);
    }

    /**
     * Decode column statistics for a proleptic TIMESTAMP without time zone. ORC records bounds in
     * the same shifted representation {@link #toStatisticsTimestamp} uses.
     */
    public static Timestamp fromOrcStatistics(long orcMillis, int orcNanos) {
        long time = undoWriteShiftAndRestore(orcMillis, orcNanos);
        return Timestamp.fromEpochMillis(time, nanoOfMillisecond(time, orcNanos));
    }

    public static Timestamp fromOrcVector(
            long orcMillis, int orcNanos, boolean shiftedNegativeTimestampWrite) {
        long time = orcMillis;
        if (shiftedNegativeTimestampWrite) {
            time = undoWriteShiftAndRestore(orcMillis, orcNanos);
            if (time == -1 && orcNanos >= 999_999_000) {
                return Timestamp.fromEpochMillis(-1, 999_999);
            }
            if (time == -1000 && orcNanos >= 999_000_000) {
                return Timestamp.fromEpochMillis(-1, 999_999);
            }
            if (time == 999 && (orcNanos == 999_999_000 || orcNanos == 999_999_999)) {
                return Timestamp.fromEpochMillis(-1, 999_999);
            }
            if (time == 0 && orcNanos == 999_999_000) {
                return Timestamp.fromEpochMillis(-1, 999_999);
            }
        } else {
            time = restoreWallClockMillis(orcMillis, orcNanos);
        }
        return Timestamp.fromEpochMillis(time, nanoOfMillisecond(time, orcNanos));
    }

    private static long undoWriteShiftAndRestore(long orcMillis, int orcNanos) {
        return restoreWallClockMillis(undoWriteShift(orcMillis, orcNanos), orcNanos);
    }

    private static int nanoOfMillisecond(long epochMillis, int orcNanos) {
        int baseNanos = (int) (Math.floorMod(epochMillis, 1000L) * 1_000_000L);
        int nanoOfMillisecond = orcNanos - baseNanos;
        if (nanoOfMillisecond < 0 || nanoOfMillisecond >= 1_000_000) {
            nanoOfMillisecond = orcNanos % 1_000_000;
        }
        return nanoOfMillisecond;
    }

    private static long undoWriteShift(long orcMillis, int orcNanos) {
        if (orcMillis >= 0) {
            return orcMillis;
        }
        int nanoOfMillisecond = nanoOfMillisecond(orcMillis, orcNanos);
        int vecNanos = (int) (Math.floorMod(orcMillis, 1000L) * 1_000_000L + nanoOfMillisecond);
        if (vecNanos > 999_999) {
            return orcMillis + 1000L;
        }
        return orcMillis;
    }
}
