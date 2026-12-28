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

package org.apache.paimon.flink.action.cdc;

import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecord;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.InstantiationUtil;

import java.util.ArrayList;
import java.util.List;

/**
 * A record parser which checkpoints the fields that {@link ComputedColumnResolver} resolved for
 * each source table.
 *
 * <p>Without the checkpointed fields, a restart which resumes from an offset before a sparse record
 * would replay that record against a parser which has never seen the fields of its table, and the
 * unresolved reference would fail the job on every attempt. The fields are unioned between
 * subtasks, so every subtask can resolve any table after a rescale.
 */
public class ComputedColumnsStatefulParser
        extends RichFlatMapFunction<CdcSourceRecord, RichCdcMultiplexRecord>
        implements CheckpointedFunction {

    private static final long serialVersionUID = 1L;

    private static final String RESOLVED_FIELDS_STATE = "paimon-computed-column-fields";

    private final FlatMapFunction<CdcSourceRecord, RichCdcMultiplexRecord> parser;
    private final ComputedColumnResolver computedColumnResolver;

    private transient ListState<byte[]> resolvedFieldsState;

    public ComputedColumnsStatefulParser(
            FlatMapFunction<CdcSourceRecord, RichCdcMultiplexRecord> parser,
            ComputedColumnResolver computedColumnResolver) {
        this.parser = parser;
        this.computedColumnResolver = computedColumnResolver;
    }

    @Override
    public void flatMap(CdcSourceRecord value, Collector<RichCdcMultiplexRecord> out)
            throws Exception {
        parser.flatMap(value, out);
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        resolvedFieldsState.clear();
        resolvedFieldsState.add(
                InstantiationUtil.serializeObject(
                        new ArrayList<>(computedColumnResolver.snapshot())));
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        resolvedFieldsState =
                context.getOperatorStateStore()
                        .getUnionListState(
                                new ListStateDescriptor<>(
                                        RESOLVED_FIELDS_STATE,
                                        PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO));
        if (context.isRestored()) {
            List<ComputedColumnResolver.TableFields> tables = new ArrayList<>();
            for (byte[] bytes : resolvedFieldsState.get()) {
                tables.addAll(deserializeTables(bytes));
            }
            computedColumnResolver.restore(tables);
        }
    }

    @SuppressWarnings("unchecked")
    private static List<ComputedColumnResolver.TableFields> deserializeTables(byte[] bytes)
            throws Exception {
        return (List<ComputedColumnResolver.TableFields>)
                InstantiationUtil.deserializeObject(
                        bytes, ComputedColumnsStatefulParser.class.getClassLoader());
    }
}
