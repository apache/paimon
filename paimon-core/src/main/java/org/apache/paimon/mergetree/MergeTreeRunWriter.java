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

package org.apache.paimon.mergetree;

import org.apache.paimon.KeyValue;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.KeyValueFileWriterFactory;
import org.apache.paimon.io.RollingFileWriter;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.utils.IOUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Writes at most one row per key in each sorted run. A partial aggregate can require two ordered
 * rows, for example a map key deletion followed by a lower timestamp.
 */
public final class MergeTreeRunWriter implements WriteBuffer.KvConsumer, AutoCloseable {

    private final KeyValueFileWriterFactory factory;
    private final int level;
    private final FileSource source;
    private final RollingFileWriter<KeyValue, DataFileMeta> first;
    @Nullable private RollingFileWriter<KeyValue, DataFileMeta> second;

    public MergeTreeRunWriter(KeyValueFileWriterFactory factory, int level, FileSource source) {
        this.factory = factory;
        this.level = level;
        this.source = source;
        first = factory.createRollingMergeTreeFileWriter(level, source);
    }

    @Override
    public void accept(KeyValue kv) throws IOException {
        first.write(kv);
    }

    @Override
    public void accept(@Nullable KeyValue previous, KeyValue current) throws IOException {
        if (previous == null) {
            first.write(current);
            return;
        }
        first.write(previous);
        if (second == null) {
            // A flush creates separate level-0 runs. A partial compaction consumes all
            // runs up to its output level, leaving the preceding level available.
            second = factory.createRollingMergeTreeFileWriter(Math.max(0, level - 1), source);
        }
        second.write(current);
    }

    @Override
    public void close() throws Exception {
        IOUtils.closeAll(first, second);
    }

    public void abort() {
        first.abort();
        if (second != null) {
            second.abort();
        }
    }

    public List<DataFileMeta> result() throws IOException {
        if (second == null) {
            return first.result();
        }
        List<DataFileMeta> result = new ArrayList<>(first.result());
        result.addAll(second.result());
        return result;
    }
}
