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

package org.apache.paimon.utils;

import org.apache.paimon.data.Timestamp;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link DateTimeUtils}. */
public class DateTimeUtilsTest {

    @Test
    public void testParseDateAndTimeOverflowReturnsNull() {
        // A component too large for an int is an invalid date or time, not a crash: the
        // contract of parseDate/parseTime is null for unparseable input. 2147483648 is
        // Integer.MAX_VALUE + 1, the smallest ten-digit value that does not fit.
        assertThat(DateTimeUtils.parseDate("2147483648-01-01")).isNull();
        assertThat(DateTimeUtils.parseDate("2147483647-01-01"))
                .isNull(); // in range, but not a year
        assertThat(DateTimeUtils.parseDate("99999999999-01-01")).isNull();
        assertThat(DateTimeUtils.parseDate("2024-99999999999-01")).isNull();
        assertThat(DateTimeUtils.parseDate("2024-01-99999999999")).isNull();
        assertThat(DateTimeUtils.parseTime("99999999999:00:00")).isNull();

        // Sanity: valid values still parse.
        assertThat(DateTimeUtils.parseDate("2024-01-15")).isNotNull();
        assertThat(DateTimeUtils.parseTime("12:30:00")).isNotNull();

        // Zero-padded components whose value still fits an int must keep parsing: the range
        // guard has to judge the value, not the digit count, or previously accepted padded
        // dates/times would silently turn into NULL.
        assertThat(DateTimeUtils.parseDate("00000002024-01-15"))
                .isEqualTo(DateTimeUtils.parseDate("2024-01-15"));
        assertThat(DateTimeUtils.parseTime("00000000012:30:00"))
                .isEqualTo(DateTimeUtils.parseTime("12:30:00"));
    }

    @Test
    public void testFormatLocalDateTime() {
        LocalDateTime time = LocalDateTime.of(2023, 8, 30, 12, 30, 59, 999_999_999);
        String[] expectations = new String[10];
        expectations[0] = "2023-08-30 12:30:59";
        expectations[1] = "2023-08-30 12:30:59.9";
        for (int i = 2; i <= 9; i++) {
            expectations[i] = expectations[i - 1] + "9";
        }

        for (int precision = 0; precision <= 9; precision++) {
            assertThat(DateTimeUtils.formatLocalDateTime(time, precision))
                    .isEqualTo(expectations[precision]);
        }
    }

    @Test
    public void testParseTimestampData() {
        String dt = "2024-01-14 19:35:00.012";
        Timestamp ts = DateTimeUtils.parseTimestampData(dt, 3);
        assertThat(dt)
                .isEqualTo(
                        ts.toLocalDateTime()
                                .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));

        dt = "2024-01-14 19:35:20";
        ts = DateTimeUtils.parseTimestampData(dt, 3);
        assertThat(dt)
                .isEqualTo(
                        ts.toLocalDateTime()
                                .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));

        dt = "2024-01-14";
        ts = DateTimeUtils.parseTimestampData(dt, 3);
        assertThat(dt)
                .isEqualTo(ts.toLocalDateTime().format(DateTimeFormatter.ofPattern("yyyy-MM-dd")));
    }

    @Test
    public void testParseTimestampDataInvalidCalendarDate() {
        for (String text :
                new String[] {
                    "2023-02-29 12:00:00", "2024-04-31", "2023-2-29T24:00", "2024-04-31 24:00:00"
                }) {
            assertThatThrownBy(() -> DateTimeUtils.parseTimestampData(text, 3))
                    .isInstanceOf(DateTimeParseException.class);
            assertThatThrownBy(
                            () -> DateTimeUtils.parseTimestampData(text, 3, DateTimeUtils.UTC_ZONE))
                    .isInstanceOf(DateTimeParseException.class);
        }
        assertParsedTimestamp("2024-02-29 12:00:00", LocalDateTime.of(2024, 2, 29, 12, 0));
        assertParsedTimestamp("2024-02-29T24:00", LocalDateTime.of(2024, 3, 1, 0, 0));
        assertParsedTimestamp("2024-12-31 24:00:00", LocalDateTime.of(2025, 1, 1, 0, 0));
    }

    @Test
    public void testParseTimestampDataInYearZero() {
        LocalDateTime lowest = LocalDateTime.of(0, 1, 1, 0, 0);
        String formatted = DateTimeUtils.formatLocalDateTime(lowest, 3);
        assertThat(formatted).isEqualTo("0000-01-01 00:00:00.000");
        assertParsedTimestamp(formatted, lowest);
        assertParsedTimestamp("0000-02-29", LocalDateTime.of(0, 2, 29, 0, 0));
        assertThat(DateTimeUtils.toLocalDateTime("0000-02-29T12:34:56.123456789", 6))
                .isEqualTo(LocalDateTime.of(0, 2, 29, 12, 34, 56, 123_456_000));
    }

    private static void assertParsedTimestamp(String text, LocalDateTime expected) {
        Timestamp timestamp = Timestamp.fromLocalDateTime(expected);
        assertThat(DateTimeUtils.parseTimestampData(text, 3)).isEqualTo(timestamp);
        assertThat(DateTimeUtils.parseTimestampData(text, 3, DateTimeUtils.UTC_ZONE))
                .isEqualTo(timestamp);
        assertThat(DateTimeUtils.toLocalDateTime(text, 3)).isEqualTo(expected);
    }

    @Test
    public void testParseTimestampDataYearBounds() {
        assertParsedTimestamp("+00001-1-1", LocalDateTime.of(1, 1, 1, 0, 0));
        assertParsedTimestamp("1969-12-31", LocalDateTime.of(1969, 12, 31, 0, 0));
        assertParsedTimestamp("9999-12-31", LocalDateTime.of(9999, 12, 31, 0, 0));
        assertParsedTimestamp("+10000-01-01", LocalDateTime.of(10000, 1, 1, 0, 0));
        for (String text : new String[] {"-0001-01-01", "+00000-12-31 24:00:00", "0000-13-01"}) {
            assertThatThrownBy(() -> DateTimeUtils.parseTimestampData(text, 3))
                    .isInstanceOf(DateTimeParseException.class);
        }
    }

    @Test
    public void testParseTimestampDataRejectsMissingSeparator() {
        assertThatThrownBy(() -> DateTimeUtils.parseTimestampData("2024-01-0112:30", 3))
                .isInstanceOf(DateTimeParseException.class);
        assertThatThrownBy(() -> DateTimeUtils.parseTimestampData("2024-01-14 19:35", 3))
                .isInstanceOf(DateTimeParseException.class);
    }

    @Test
    public void testParseTimestampDataWrittenByToString() {
        for (LocalDateTime time :
                new LocalDateTime[] {
                    LocalDateTime.of(2024, 1, 1, 12, 30),
                    LocalDateTime.of(2024, 1, 1, 0, 0),
                    LocalDateTime.of(2024, 1, 1, 1, 2, 3),
                    LocalDateTime.of(2024, 1, 1, 1, 2, 3, 456_000),
                    LocalDateTime.of(1, 1, 1, 0, 0)
                }) {
            String dt = Timestamp.fromLocalDateTime(time).toString();
            assertThat(DateTimeUtils.parseTimestampData(dt, 6).toLocalDateTime()).isEqualTo(time);
        }
    }

    @Test
    public void testTimestamp() {
        int nanos = 100;
        java.sql.Timestamp timestamp = new java.sql.Timestamp(System.currentTimeMillis());
        for (int i = 0; i < 2000; i++) {
            timestamp = new java.sql.Timestamp(timestamp.getTime() + 60 * 1000);
            timestamp.setNanos(nanos + timestamp.getNanos());

            Timestamp t1 = Timestamp.fromSQLTimestamp(timestamp);
            Timestamp t2 = DateTimeUtils.toInternal(timestamp.getTime(), nanos);
            assertThat(t1).isEqualTo(t2);
        }
    }

    @Test
    public void testToInternalWithChangedTimeZone() {
        TimeZone timeZone = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            java.sql.Timestamp ts = java.sql.Timestamp.valueOf("2024-06-01 00:00:00");
            Timestamp ts1 = DateTimeUtils.toInternal(ts.getTime(), ts.getNanos());
            assertThat(ts1.toString()).isEqualTo("2024-06-01T00:00");

            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
            Timestamp ts2 = DateTimeUtils.toInternal(ts.getTime(), ts.getNanos());
            assertThat(ts2.toString()).isEqualTo("2024-06-01T08:00");
        } finally {
            TimeZone.setDefault(timeZone);
        }
    }

    @Test
    public void testTruncateDropsSubPrecisionFraction() {
        // A fractional second below 0.1s has leading zeros in its nano representation.
        // The narrowing cast to precision 3 must drop all nanoseconds below the millisecond.
        Timestamp nineNanos = Timestamp.fromLocalDateTime(LocalDateTime.of(1970, 1, 1, 0, 0, 0, 9));
        assertThat(nineNanos.toLocalDateTime().getNano()).isEqualTo(9);
        assertThat(DateTimeUtils.truncate(nineNanos, 3).toLocalDateTime().getNano()).isEqualTo(0);

        // Truncating .000123456 to precision 6 must keep exactly 6 fractional digits (.000123).
        Timestamp micros =
                Timestamp.fromLocalDateTime(LocalDateTime.of(1970, 1, 1, 0, 0, 0, 123_456));
        assertThat(micros.toLocalDateTime().getNano()).isEqualTo(123_456);
        assertThat(DateTimeUtils.truncate(micros, 6).toLocalDateTime().getNano())
                .isEqualTo(123_000);
    }

    @Test
    public void testTruncateIsIdempotent() {
        // An already-truncated value stays unchanged when truncated again to the same precision.
        Timestamp truncated =
                Timestamp.fromLocalDateTime(LocalDateTime.of(1970, 1, 1, 0, 0, 0, 123_000));
        assertThat(DateTimeUtils.truncate(truncated, 6).toLocalDateTime().getNano())
                .isEqualTo(123_000);
    }

    @Test
    public void testTruncateNoOpAtMaxPrecision() {
        // Precision 9 preserves all nanoseconds.
        Timestamp full =
                Timestamp.fromLocalDateTime(LocalDateTime.of(1970, 1, 1, 0, 0, 0, 123_456_789));
        assertThat(DateTimeUtils.truncate(full, 9).toLocalDateTime().getNano())
                .isEqualTo(123_456_789);
    }

    @Test
    public void testTruncatePreEpoch() {
        // A pre-epoch value has a negative millisecond, so dropping the sub-precision digits has
        // to floor: rounding toward zero would move the value forward in time instead.
        Timestamp preEpoch =
                Timestamp.fromLocalDateTime(
                        LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000));
        assertThat(preEpoch.getMillisecond()).isEqualTo(-1);

        assertThat(DateTimeUtils.truncate(preEpoch, 0).toLocalDateTime())
                .isEqualTo(LocalDateTime.of(1969, 12, 31, 23, 59, 59));
        assertThat(DateTimeUtils.truncate(preEpoch, 2).toLocalDateTime())
                .isEqualTo(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 990_000_000));
    }

    @Test
    public void testUnixTimestampPreEpoch() {
        // -1500 epoch millis is 1969-12-31 23:59:58.500, whose epoch second is -2.
        assertThat(DateTimeUtils.unixTimestamp(-1500)).isEqualTo(-2);
        assertThat(DateTimeUtils.unixTimestamp(-1000)).isEqualTo(-1);
        assertThat(DateTimeUtils.unixTimestamp(-1)).isEqualTo(-1);
        assertThat(DateTimeUtils.unixTimestamp(1500)).isEqualTo(1);
    }
}
