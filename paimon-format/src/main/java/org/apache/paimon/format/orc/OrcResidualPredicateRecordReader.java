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

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.reader.RecordReader;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;

/** Applies Paimon predicates after ORC when SearchArgument pushdown is not safe for a file. */
final class OrcResidualPredicateRecordReader implements FileRecordReader<InternalRow> {

    private final FileRecordReader<InternalRow> delegate;
    private final List<Predicate> predicates;

    OrcResidualPredicateRecordReader(
            FileRecordReader<InternalRow> delegate, List<Predicate> predicates) {
        this.delegate = delegate;
        this.predicates = predicates;
    }

    @Nullable
    @Override
    public FileRecordIterator<InternalRow> readBatch() throws IOException {
        FileRecordIterator<InternalRow> batch = delegate.readBatch();
        if (batch == null) {
            return null;
        }
        RecordReader.RecordIterator<InternalRow> filtered =
                batch.filter(row -> predicates.stream().allMatch(p -> p.test(row)));
        return new FileRecordIterator<InternalRow>() {
            @Nullable
            @Override
            public InternalRow next() throws IOException {
                return filtered.next();
            }

            @Override
            public void releaseBatch() {
                filtered.releaseBatch();
            }

            @Override
            public long returnedPosition() {
                return batch.returnedPosition();
            }

            @Override
            public Path filePath() {
                return batch.filePath();
            }
        };
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }
}
