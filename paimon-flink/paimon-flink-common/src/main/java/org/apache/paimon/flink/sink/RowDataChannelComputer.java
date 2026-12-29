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

package org.apache.paimon.flink.sink;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.sink.ChannelComputer;
import org.apache.paimon.table.sink.FixedBucketRowKeyExtractor;
import org.apache.paimon.table.sink.KeyAndBucketExtractor;

import javax.annotation.Nullable;

/** {@link ChannelComputer} for {@link InternalRow}. */
public class RowDataChannelComputer implements ChannelComputer<InternalRow> {

    private static final long serialVersionUID = 1L;

    @Nullable private final TableSchema schema;
    @Nullable private final KeyAndBucketExtractor<InternalRow> suppliedExtractor;

    protected transient int numChannels;
    protected transient KeyAndBucketExtractor<InternalRow> extractor;

    public RowDataChannelComputer(KeyAndBucketExtractor<InternalRow> extractor) {
        this.schema = null;
        this.suppliedExtractor = extractor;
    }

    public RowDataChannelComputer(TableSchema schema) {
        this.schema = schema;
        this.suppliedExtractor = null;
    }

    @Override
    public void setup(int numChannels) {
        this.numChannels = numChannels;
        this.extractor =
                suppliedExtractor == null
                        ? new FixedBucketRowKeyExtractor(schema)
                        : suppliedExtractor;
    }

    @Override
    public int channel(InternalRow record) {
        extractor.setRecord(record);
        return channel(extractor.partition(), extractor.bucket());
    }

    public int channel(BinaryRow partition, int bucket) {
        return ChannelComputer.select(partition, bucket, numChannels);
    }

    @Override
    public String toString() {
        return "shuffle by bucket";
    }
}
