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

package org.apache.paimon.mergetree.compact;

import org.apache.paimon.KeyValue;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.BucketedDvMaintainer;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.mergetree.lookup.PositionedKeyValue;
import org.apache.paimon.utils.FieldsComparator;
import org.apache.paimon.utils.ProjectedRow;

import java.util.function.Function;

/** Deduplicates against a higher-level row using its sequence fields and file position. */
public class SequenceLookupMergeFunctionWrapper implements MergeFunctionWrapper<ChangelogResult> {

    private final MergeFunction<KeyValue> mergeFunction;
    private final Function<InternalRow, PositionedKeyValue> lookup;
    private final BucketedDvMaintainer dvMaintainer;
    private final boolean ignoreDelete;
    private final ProjectedRow projectedCandidate;
    private final FieldsComparator sequenceComparator;
    private final ChangelogResult reusedResult = new ChangelogResult();

    private boolean containsHighLevel;

    public SequenceLookupMergeFunctionWrapper(
            MergeFunction<KeyValue> mergeFunction,
            Function<InternalRow, PositionedKeyValue> lookup,
            BucketedDvMaintainer dvMaintainer,
            boolean ignoreDelete,
            int[] projection,
            FieldsComparator sequenceComparator) {
        this.mergeFunction = mergeFunction;
        this.lookup = lookup;
        this.dvMaintainer = dvMaintainer;
        this.ignoreDelete = ignoreDelete;
        this.projectedCandidate = ProjectedRow.from(projection);
        this.sequenceComparator = sequenceComparator;
    }

    @Override
    public void reset() {
        mergeFunction.reset();
        containsHighLevel = false;
    }

    @Override
    public void add(KeyValue kv) {
        containsHighLevel |= kv.level() > 0;
        mergeFunction.add(kv);
    }

    @Override
    public ChangelogResult getResult() {
        reusedResult.reset();
        KeyValue candidate = mergeFunction.getResult();
        if (candidate == null || containsHighLevel) {
            return reusedResult.setResult(candidate);
        }

        PositionedKeyValue hit = lookup.apply(candidate.key());
        if (hit == null) {
            return reusedResult.setResult(candidate);
        }

        KeyValue previous = hit.keyValue();
        if ((ignoreDelete && !previous.isAdd()) || compareSequence(previous, candidate) < 0) {
            dvMaintainer.notifyNewDeletion(hit.fileName(), hit.rowPosition());
        } else {
            // Keep the winning row in its original file while its position is live.
            DeletionVector dv = dvMaintainer.deletionVectorOf(hit.fileName()).orElse(null);
            if (dv == null || !dv.isDeleted(hit.rowPosition())) {
                return reusedResult;
            }
        }
        return reusedResult.setResult(candidate);
    }

    private int compareSequence(KeyValue previous, KeyValue candidate) {
        int cmp =
                sequenceComparator.compare(
                        previous.value(), projectedCandidate.replaceRow(candidate.value()));
        return cmp != 0 ? cmp : Long.compare(previous.sequenceNumber(), candidate.sequenceNumber());
    }
}
