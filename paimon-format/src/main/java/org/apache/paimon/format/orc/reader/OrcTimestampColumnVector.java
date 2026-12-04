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

package org.apache.paimon.format.orc.reader;

import org.apache.paimon.data.Timestamp;
import org.apache.paimon.format.orc.OrcTimestampUtil;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.utils.DateTimeUtils;

import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;

/**
 * This column vector is used to adapt hive's TimestampColumnVector to Paimon's
 * TimestampColumnVector.
 */
public class OrcTimestampColumnVector extends AbstractOrcColumnVector
        implements org.apache.paimon.data.columnar.TimestampColumnVector {
    private final Boolean legacyTimestampLtzType;
    private final DataType dataType;
    private final TimestampColumnVector vector;

    public OrcTimestampColumnVector(
            ColumnVector vector,
            VectorizedRowBatch orcBatch,
            DataType dataType,
            boolean legacyTimestampLtzType) {
        super(vector, orcBatch);
        this.vector = (TimestampColumnVector) vector;
        this.dataType = dataType;
        this.legacyTimestampLtzType = legacyTimestampLtzType;
    }

    @Override
    public Timestamp getTimestamp(int i, int precision) {
        i = rowMapper(i);
        int nanos = vector.nanos[i];
        long time = vector.time[i];
        // Legacy TIMESTAMP_LTZ is still the historical local-zone encoding.
        if (!(dataType instanceof TimestampType) && legacyTimestampLtzType) {
            return DateTimeUtils.toInternal(time, nanos % 1_000_000);
        }
        // Files written with the proleptic footer store a floored second. ORC subtracts one
        // second for a negative fractional timestamp; put that second back. Older hybrid files
        // already round-trip without it.
        if (dataType instanceof TimestampType && vector.usingProlepticCalendar()) {
            time = OrcTimestampUtil.restoreWallClockMillis(time, nanos);
        }
        return Timestamp.fromEpochMillis(time, nanos % 1_000_000);
    }
}
