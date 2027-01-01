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

package org.apache.paimon.io;

import org.apache.paimon.deletionvectors.Bitmap64DeletionVector;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.fileindex.FileIndexPredicate;
import org.apache.paimon.fileindex.FileIndexResult;
import org.apache.paimon.fileindex.bitmap.BitmapIndexResult;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.utils.RoaringBitmap32;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

import static org.apache.paimon.utils.ListUtils.isNullOrEmpty;

/** Evaluate file index result. */
public class FileIndexEvaluator {

    public static FileIndexResult evaluate(
            FileIO fileIO,
            TableSchema dataSchema,
            List<Predicate> dataFilter,
            @Nullable TopN topN,
            @Nullable Integer limit,
            DataFilePathFactory dataFilePathFactory,
            DataFileMeta file,
            @Nullable DeletionVector dv)
            throws IOException {
        return evaluate(
                fileIO, dataSchema, dataFilter, topN, limit, dataFilePathFactory, file, dv, 0L);
    }

    /**
     * Evaluates a file index with a deletion vector whose positions may be relative to a containing
     * file range.
     *
     * @param fileOffset offset from this file's local position to the deletion vector position
     */
    public static FileIndexResult evaluate(
            FileIO fileIO,
            TableSchema dataSchema,
            List<Predicate> dataFilter,
            @Nullable TopN topN,
            @Nullable Integer limit,
            DataFilePathFactory dataFilePathFactory,
            DataFileMeta file,
            @Nullable DeletionVector dv,
            long fileOffset)
            throws IOException {
        return evaluate(
                fileIO,
                dataSchema,
                dataFilter,
                topN,
                limit,
                dataFilePathFactory,
                file,
                dv,
                fileOffset,
                false);
    }

    public static FileIndexResult evaluate(
            FileIO fileIO,
            TableSchema dataSchema,
            List<Predicate> dataFilter,
            @Nullable TopN topN,
            @Nullable Integer limit,
            DataFilePathFactory dataFilePathFactory,
            DataFileMeta file,
            @Nullable DeletionVector dv,
            long fileOffset,
            boolean ignoreUnknownType)
            throws IOException {
        // File index selections use 32-bit positions. Fall back when they cannot safely represent
        // the file or its deletion vector.
        if (file.rowCount() > RoaringBitmap32.MAX_VALUE || dv instanceof Bitmap64DeletionVector) {
            return FileIndexResult.REMAIN;
        }

        if (isNullOrEmpty(dataFilter) && topN == null) {
            if (limit == null) {
                return FileIndexResult.REMAIN;
            } else {
                // limit can not work with other predicates.
                return createBaseSelection(file, dv, fileOffset).limit(limit);
            }
        }

        try (FileIndexPredicate predicate =
                createFileIndexPredicate(fileIO, dataSchema, dataFilePathFactory, file)) {
            if (predicate == null) {
                return FileIndexResult.REMAIN;
            }

            BitmapIndexResult selection = createBaseSelection(file, dv, fileOffset);
            FileIndexResult result;
            if (!isNullOrEmpty(dataFilter)) {
                Predicate filter = PredicateBuilder.and(dataFilter.toArray(new Predicate[0]));
                result = predicate.evaluate(filter, ignoreUnknownType);
                result = result.and(selection);
            } else if (topN != null) {
                // 1. TopN cannot work with filter, because a filter may not completely filter out
                // all records, any unfiltered records can affect the calculation results of TopN
                // 2. evaluateTopN with selection, because we must filter out the data based on
                // deletion vector before selecting TopN records.
                result = predicate.evaluateTopN(topN, selection, ignoreUnknownType);
            } else {
                return FileIndexResult.REMAIN;
            }

            if (!result.remain()) {
                return FileIndexResult.SKIP;
            }

            // if all position selected, or if only and not the deletion
            // the effect will not obvious, just return REMAIN.
            if (Objects.equals(result, selection)) {
                return FileIndexResult.REMAIN;
            }

            return result;
        }
    }

    /**
     * Intersects a previously evaluated file-index result with the live rows from a deletion
     * vector.
     *
     * <p>The file index uses positions local to {@code file}, while a deletion vector may use
     * positions relative to the merged group's anchor range. {@code fileOffset} converts the latter
     * to the former. Keeping this operation separate from {@link #evaluate} allows callers to reuse
     * an index result instead of reading the file-index sidecar a second time.
     *
     * <p>Only bitmap index results can be narrowed to a subset of live rows. A non-bitmap result
     * remains conservative, except that an empty live-row selection always proves that the file can
     * be skipped.
     */
    public static FileIndexResult intersectDeletionVector(
            FileIndexResult result,
            DataFileMeta file,
            @Nullable DeletionVector dv,
            long fileOffset) {
        if (file.rowCount() > RoaringBitmap32.MAX_VALUE
                || dv == null
                || dv.isEmpty()
                || dv instanceof Bitmap64DeletionVector) {
            return result;
        }
        BitmapIndexResult liveRows = createBaseSelection(file, dv, fileOffset);
        if (!liveRows.remain()) {
            return FileIndexResult.SKIP;
        }
        if (result instanceof BitmapIndexResult) {
            FileIndexResult intersected = result.and(liveRows);
            return intersected.remain() ? intersected : FileIndexResult.SKIP;
        }
        return result;
    }

    /** Returns all local file positions minus the positions deleted by a bitmap DV. */
    private static BitmapIndexResult createBaseSelection(
            DataFileMeta file, @Nullable DeletionVector dv, long fileOffset) {
        BitmapIndexResult selection =
                new BitmapIndexResult(() -> RoaringBitmap32.bitmapOfRange(0, file.rowCount()));
        if (dv instanceof BitmapDeletionVector) {
            RoaringBitmap32 deletion = ((BitmapDeletionVector) dv).get();
            if (fileOffset != 0) {
                RoaringBitmap32 localDeletion = new RoaringBitmap32();
                Iterator<Integer> iterator = deletion.iterator();
                while (iterator.hasNext()) {
                    long localPosition = (long) iterator.next() - fileOffset;
                    if (localPosition >= 0 && localPosition < file.rowCount()) {
                        localDeletion.add((int) localPosition);
                    }
                }
                deletion = localDeletion;
            }
            selection = selection.andNot(deletion);
        }
        return selection;
    }

    /**
     * Returns whether {@code file} carries either an embedded file index or an external {@code
     * .index} sidecar in {@link DataFileMeta#extraFiles()}.
     */
    public static boolean hasFileIndex(@Nullable DataFileMeta file) {
        if (file == null) {
            return false;
        }
        if (file.embeddedIndex() != null) {
            return true;
        }
        List<String> extraFiles = file.extraFiles();
        if (extraFiles != null) {
            for (int i = 0; i < extraFiles.size(); i++) {
                if (isIndexFile(extraFiles.get(i))) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean isIndexFile(@Nullable String fileName) {
        return fileName != null && fileName.endsWith(DataFilePathFactory.INDEX_PATH_SUFFIX);
    }

    @Nullable
    private static FileIndexPredicate createFileIndexPredicate(
            FileIO fileIO,
            TableSchema dataSchema,
            DataFilePathFactory dataFilePathFactory,
            DataFileMeta file)
            throws IOException {
        byte[] embeddedIndex = file.embeddedIndex();
        if (embeddedIndex != null) {
            return new FileIndexPredicate(embeddedIndex, dataSchema.logicalRowType());
        }
        String indexFile = null;
        List<String> extraFiles = file.extraFiles();
        if (extraFiles != null) {
            for (int i = 0; i < extraFiles.size(); i++) {
                String name = extraFiles.get(i);
                if (isIndexFile(name)) {
                    if (indexFile != null) {
                        List<String> indexFiles = new ArrayList<>();
                        for (int j = 0; j < extraFiles.size(); j++) {
                            String extraFile = extraFiles.get(j);
                            if (isIndexFile(extraFile)) {
                                indexFiles.add(extraFile);
                            }
                        }
                        throw new RuntimeException(
                                "Found more than one index file for one data file: "
                                        + String.join(" and ", indexFiles));
                    }
                    indexFile = name;
                }
            }
        }
        if (indexFile == null) {
            return null;
        }
        return new FileIndexPredicate(
                dataFilePathFactory.toAlignedPath(indexFile, file),
                fileIO,
                dataSchema.logicalRowType());
    }
}
