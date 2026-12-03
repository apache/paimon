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

package org.apache.paimon.flink.globalindex;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.flink.utils.BoundedOneInputOperator;
import org.apache.paimon.flink.utils.BoundedTwoInputOperator;
import org.apache.paimon.flink.utils.InternalTypeInfo;
import org.apache.paimon.globalindex.rtree.RTreeIndexKeyExtractor;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.operators.InputSelection;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.api.transformations.StreamExchangeMode;
import org.apache.flink.streaming.api.transformations.TwoInputTransformation;
import org.apache.flink.streaming.runtime.partitioner.BroadcastPartitioner;
import org.apache.flink.streaming.runtime.partitioner.ForwardPartitioner;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.util.HashMap;
import java.util.Map;

import static org.apache.paimon.utils.Preconditions.checkState;

/** Computes one Hilbert normalization extent per sorted R-tree build task. */
final class RTreeSortInput {

    private static final RowType BOUNDS_TYPE =
            RowType.of(
                    DataTypes.INT(),
                    DataTypes.DOUBLE(),
                    DataTypes.DOUBLE(),
                    DataTypes.DOUBLE(),
                    DataTypes.DOUBLE());

    private RTreeSortInput() {}

    static DataStream<InternalRow> encode(DataStream<InternalRow> input, int parallelism) {
        InternalTypeInfo<InternalRow> boundsType = InternalTypeInfo.fromRowType(BOUNDS_TYPE);
        DataStream<InternalRow> localBounds =
                input.transform(
                                "Collect Local R-tree Bounds",
                                boundsType,
                                new AggregateBounds(false))
                        .setParallelism(parallelism);
        DataStream<InternalRow> taskBounds =
                localBounds
                        .keyBy(row -> row.getInt(0))
                        .transform("Merge R-tree Bounds", boundsType, new AggregateBounds(true))
                        .setParallelism(parallelism);

        // Materialize the envelope stream while the bounds are computed. The encoder can wait
        // for all bounds without blocking the input scan or parsing the geometry again.
        return new DataStream<>(
                input.getExecutionEnvironment(),
                new TwoInputTransformation<>(
                        new PartitionTransformation<>(
                                taskBounds.getTransformation(),
                                new BroadcastPartitioner<>(),
                                StreamExchangeMode.BATCH),
                        new PartitionTransformation<>(
                                input.getTransformation(),
                                new ForwardPartitioner<>(),
                                StreamExchangeMode.BATCH),
                        "Encode R-tree Hilbert Keys",
                        new EncodeKeys(),
                        input.getType(),
                        parallelism,
                        true));
    }

    private static final class AggregateBounds
            extends BoundedOneInputOperator<InternalRow, InternalRow> {
        private final boolean mergeSummaries;
        private transient Map<Integer, double[]> bounds;

        private AggregateBounds(boolean mergeSummaries) {
            this.mergeSummaries = mergeSummaries;
        }

        @Override
        public void open() throws Exception {
            super.open();
            bounds = new HashMap<>();
        }

        @Override
        public void processElement(StreamRecord<InternalRow> record) {
            InternalRow row = record.getValue();
            if (mergeSummaries) {
                include(row.getInt(0), row);
            } else if (!row.isNullAt(1)) {
                InternalRow envelope = row.getRow(1, 5);
                if (!envelope.isNullAt(0)) {
                    include(row.getInt(0), envelope);
                }
            }
        }

        private void include(int taskId, InternalRow envelope) {
            double minX = envelope.getDouble(1);
            double minY = envelope.getDouble(2);
            double maxX = envelope.getDouble(3);
            double maxY = envelope.getDouble(4);
            double[] extent = bounds.get(taskId);
            if (extent == null) {
                bounds.put(taskId, new double[] {minX, minY, maxX, maxY});
            } else {
                extent[0] = Math.min(extent[0], minX);
                extent[1] = Math.min(extent[1], minY);
                extent[2] = Math.max(extent[2], maxX);
                extent[3] = Math.max(extent[3], maxY);
            }
        }

        @Override
        public void endInput() {
            bounds.forEach(
                    (taskId, extent) ->
                            output.collect(
                                    new StreamRecord<>(
                                            GenericRow.of(
                                                    taskId, extent[0], extent[1], extent[2],
                                                    extent[3]))));
        }
    }

    private static final class EncodeKeys
            extends BoundedTwoInputOperator<InternalRow, InternalRow, InternalRow> {
        private transient Map<Integer, double[]> bounds;
        private boolean boundsComplete;

        @Override
        public void open() throws Exception {
            super.open();
            bounds = new HashMap<>();
        }

        @Override
        public void processElement1(StreamRecord<InternalRow> record) {
            InternalRow row = record.getValue();
            bounds.put(
                    row.getInt(0),
                    new double[] {
                        row.getDouble(1), row.getDouble(2), row.getDouble(3), row.getDouble(4)
                    });
        }

        @Override
        public void processElement2(StreamRecord<InternalRow> record) {
            InternalRow row = record.getValue();
            InternalRow envelope = row.isNullAt(1) ? null : row.getRow(1, 5);
            if (envelope == null || envelope.isNullAt(0)) {
                output.collect(record);
                return;
            }
            int taskId = row.getInt(0);
            double[] extent = bounds.get(taskId);
            checkState(extent != null, "Missing R-tree bounds for build task %s.", taskId);

            double minX = envelope.getDouble(1);
            double minY = envelope.getDouble(2);
            double maxX = envelope.getDouble(3);
            double maxY = envelope.getDouble(4);
            int key =
                    RTreeIndexKeyExtractor.hilbertKey(
                            minX, minY, maxX, maxY, extent[0], extent[1], extent[2], extent[3]);
            output.collect(
                    record.replace(
                            GenericRow.of(
                                    taskId,
                                    GenericRow.of(key, minX, minY, maxX, maxY),
                                    row.getLong(2))));
        }

        @Override
        public void endInput(int inputId) {
            if (inputId == 1) {
                boundsComplete = true;
            }
        }

        @Override
        public InputSelection nextSelection() {
            return boundsComplete ? InputSelection.SECOND : InputSelection.FIRST;
        }
    }
}
