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

package org.apache.paimon.reader;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.RecordReader.RecordIterator;

import javax.annotation.Nullable;

import java.io.IOException;

/** Merges batches by position or aligns them by row ID when ignored files can leave gaps. */
public class DataEvolutionIterator implements RecordIterator<InternalRow> {

    private final DataEvolutionRow row;
    private final RecordIterator<InternalRow>[] iterators;
    @Nullable private final int[] rowIdOffsets;
    @Nullable private final InternalRow[] candidates;

    public DataEvolutionIterator(DataEvolutionRow row, RecordIterator<InternalRow>[] iterators) {
        this(row, iterators, null);
    }

    DataEvolutionIterator(
            DataEvolutionRow row,
            RecordIterator<InternalRow>[] iterators,
            @Nullable int[] rowIdOffsets) {
        this.row = row;
        this.iterators = iterators;
        this.rowIdOffsets = rowIdOffsets;
        this.candidates = rowIdOffsets == null ? null : new InternalRow[iterators.length];
    }

    @Nullable
    @Override
    public InternalRow next() throws IOException {
        if (rowIdOffsets != null) {
            return nextByRowId();
        }
        for (int i = 0; i < iterators.length; i++) {
            if (iterators[i] != null) {
                InternalRow next = iterators[i].next();
                if (next == null) {
                    return null;
                }
                row.setRow(i, next);
            }
        }
        return row;
    }

    @Nullable
    private InternalRow nextByRowId() throws IOException {
        long target = Long.MIN_VALUE;
        for (int i = 0; i < iterators.length; i++) {
            if (iterators[i] == null) {
                continue;
            }
            InternalRow next = iterators[i].next();
            if (next == null) {
                return null;
            }
            candidates[i] = next;
            target = Math.max(target, next.getLong(rowIdOffsets[i]));
        }

        int i = 0;
        while (i < iterators.length) {
            if (iterators[i] == null) {
                i++;
                continue;
            }
            InternalRow next = candidates[i];
            long rowId = next.getLong(rowIdOffsets[i]);
            while (rowId < target) {
                next = iterators[i].next();
                if (next == null) {
                    return null;
                }
                rowId = next.getLong(rowIdOffsets[i]);
            }
            candidates[i] = next;
            if (rowId > target) {
                target = rowId;
                i = 0;
            } else {
                i++;
            }
        }
        for (i = 0; i < candidates.length; i++) {
            if (candidates[i] != null) {
                row.setRow(i, candidates[i]);
            }
        }
        return row;
    }

    @Override
    public void releaseBatch() {
        for (RecordIterator<InternalRow> iterator : iterators) {
            if (iterator != null) {
                iterator.releaseBatch();
            }
        }
    }
}
