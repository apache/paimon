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

package org.apache.paimon.globalindex;

import org.apache.paimon.io.DataInputView;
import org.apache.paimon.io.DataInputViewStreamWrapper;
import org.apache.paimon.io.DataOutputView;
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.utils.FloatUtils;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * Indexed split for global index.
 *
 * <p>Row ranges use the coordinate system of the table read path. Data Evolution reads them as
 * stable row IDs, while primary-key raw reads use them as physical positions in the split's single
 * data file. Scores, when present, follow the expanded row-range order.
 */
public class IndexedSplit implements Split {

    private static final long serialVersionUID = 1L;
    private static final long MAGIC = -938472394838495695L;
    private static final int VERSION = 2;

    private DataSplit split;
    private List<Range> rowRanges;
    @Nullable private float[] scores;
    @Nullable private Predicate evaluatedPredicate;

    public IndexedSplit(DataSplit split, List<Range> rowRanges, @Nullable float[] scores) {
        this(split, rowRanges, scores, null);
    }

    IndexedSplit(
            DataSplit split,
            List<Range> rowRanges,
            @Nullable float[] scores,
            @Nullable Predicate evaluatedPredicate) {
        this.split = split;
        this.rowRanges = rowRanges;
        this.scores = scores;
        this.evaluatedPredicate = evaluatedPredicate;
    }

    /** Whether the index has already evaluated this entire predicate exactly. */
    public boolean evaluates(@Nullable Predicate predicate) {
        return evaluatedPredicate != null && evaluatedPredicate.equals(predicate);
    }

    public DataSplit dataSplit() {
        return split;
    }

    public List<Range> rowRanges() {
        return rowRanges;
    }

    @Nullable
    public float[] scores() {
        return scores;
    }

    @Override
    public long rowCount() {
        return rowRanges.stream().mapToLong(r -> r.to - r.from + 1).sum();
    }

    @Override
    public OptionalLong mergedRowCount() {
        return OptionalLong.of(rowCount());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        IndexedSplit that = (IndexedSplit) o;

        return split.equals(that.split)
                && rowRanges.equals(that.rowRanges)
                && Objects.equals(evaluatedPredicate, that.evaluatedPredicate)
                && FloatUtils.equals(scores, that.scores, 0.00001f);
    }

    @Override
    public String toString() {
        return "IndexedSplit{"
                + "split="
                + split
                + ", rowRanges="
                + rowRanges
                + ", scores="
                + Arrays.toString(scores)
                + '}';
    }

    @Override
    public int hashCode() {
        return Objects.hash(split, rowRanges, Arrays.hashCode(scores), evaluatedPredicate);
    }

    public void serialize(DataOutputView out) throws IOException {
        // Cross-language readers consume v1 and recheck the predicate themselves.
        serialize(out, 1);
    }

    private void serialize(DataOutputView out, int version) throws IOException {
        out.writeLong(MAGIC);
        out.writeInt(version);
        split.serialize(out);
        out.writeInt(rowRanges.size());
        for (Range range : rowRanges) {
            out.writeLong(range.from);
            out.writeLong(range.to);
        }
        if (scores != null) {
            out.writeBoolean(true);
            out.writeInt(scores.length);
            for (Float score : scores) {
                out.writeFloat(score);
            }
        } else {
            out.writeBoolean(false);
        }
        if (version >= 2) {
            byte[] bytes = InstantiationUtil.serializeObject(evaluatedPredicate);
            out.writeInt(bytes.length);
            out.write(bytes);
        }
    }

    public static IndexedSplit deserialize(DataInputView in) throws IOException {
        long magic = in.readLong();
        if (magic != MAGIC) {
            throw new IOException("Corrupted IndexedSplit: wrong magic number " + magic);
        }
        int version = in.readInt();
        if (version != 1 && version != VERSION) {
            throw new IOException("Unsupported IndexedSplit version: " + version);
        }
        DataSplit split = DataSplit.deserialize(in);
        int rangeSize = in.readInt();
        List<Range> rowRanges = new java.util.ArrayList<>(rangeSize);
        for (int i = 0; i < rangeSize; i++) {
            long from = in.readLong();
            long to = in.readLong();
            rowRanges.add(new Range(from, to));
        }
        float[] scores = null;
        boolean hasScores = in.readBoolean();
        if (hasScores) {
            int scoresLength = in.readInt();
            scores = new float[scoresLength];
            for (int i = 0; i < scoresLength; i++) {
                scores[i] = in.readFloat();
            }
        }
        Predicate evaluatedPredicate = null;
        if (version >= 2) {
            byte[] bytes = new byte[in.readInt()];
            in.readFully(bytes);
            try {
                evaluatedPredicate =
                        InstantiationUtil.deserializeObject(
                                bytes, IndexedSplit.class.getClassLoader());
            } catch (ClassNotFoundException e) {
                throw new IOException("Failed to deserialize evaluated predicate", e);
            }
        }
        return new IndexedSplit(split, rowRanges, scores, evaluatedPredicate);
    }

    private void writeObject(ObjectOutputStream out) throws IOException {
        serialize(new DataOutputViewStreamWrapper(out), evaluatedPredicate == null ? 1 : VERSION);
    }

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        IndexedSplit other = deserialize(new DataInputViewStreamWrapper(in));

        this.split = other.split;
        this.rowRanges = other.rowRanges;
        this.scores = other.scores;
        this.evaluatedPredicate = other.evaluatedPredicate;
    }
}
