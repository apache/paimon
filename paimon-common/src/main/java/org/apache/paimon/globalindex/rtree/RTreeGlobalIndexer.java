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

package org.apache.paimon.globalindex.rtree;

import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexKeyExtractor;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.SortedGlobalIndexer;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.util.List;
import java.util.concurrent.ExecutorService;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * The {@link SortedGlobalIndexer} for an R-tree index on one GEOMETRY column. The index manifest
 * stores a bounding box for each file. Each file packs its non-empty geometries into an independent
 * tree.
 *
 * <pre>
 *                            R-tree global index
 *                                      |
 *                        Index manifest (file bounds)
 *                           /                      \
 *      +-----------------------------+  +-----------------------------+
 *      | File A: [0,10] x [0,10]     |  | File B: [100,110] x [0,10]  |
 *      +-----------------------------+  +-----------------------------+
 *      |          Root page          |  |          Root page          |
 *      |           /     \           |  |           /     \           |
 *      |       Branch   Branch       |  |       Branch   Branch       |
 *      |        / \       / \        |  |        / \       / \        |
 *      |     Leaf pages (row IDs)    |  |     Leaf pages (row IDs)    |
 *      +-----------------------------+  +-----------------------------+
 * </pre>
 *
 * <p>A query for [3,4] x [3,4] skips file B using the manifest. The reader starts at the root of
 * file A and follows intersecting child boxes to the leaf pages. See {@link RTreeIndexWriter} for
 * the byte layout of a file.
 *
 * <p>In a sorted build, the key extractor gives the shared sorter a Hilbert key for each geometry
 * envelope. The shared writer rolls files, and each {@link RTreeIndexWriter} packs one file.
 */
public class RTreeGlobalIndexer implements SortedGlobalIndexer {

    private final DataField field;
    private final int pageSize;
    private final RTreeIndexReadContext readContext;
    private final int readBatchBytes;
    private final int readFileConcurrency;

    public RTreeGlobalIndexer(DataField field, Options options) {
        checkArgument(
                field.type().is(DataTypeRoot.GEOMETRY),
                "R-tree index requires GEOMETRY, but field '%s' is %s.",
                field.name(),
                field.type());
        this.field = field;
        pageSize = options.get(RTreeIndexOptions.PAGE_SIZE);
        int cachePages = options.get(RTreeIndexOptions.READ_CACHE_PAGES);
        checkArgument(pageSize >= 2 && pageSize <= 4096, "R-tree page size must be in [2, 4096].");
        checkArgument(cachePages >= 0, "R-tree cache page count must be non-negative.");
        long cacheBytes = options.get(RTreeIndexOptions.READ_CACHE_SIZE).getBytes();
        if (!options.contains(RTreeIndexOptions.READ_CACHE_SIZE)
                && options.contains(RTreeIndexOptions.READ_CACHE_PAGES)) {
            cacheBytes = (long) cachePages * RTreeIndexFile.pageBytes(pageSize);
        }
        checkArgument(cacheBytes >= 0, "R-tree cache size must be non-negative.");
        long batchBytes = options.get(RTreeIndexOptions.READ_BATCH_SIZE).getBytes();
        checkArgument(
                batchBytes >= 4096 && batchBytes <= 16 * 1024 * 1024,
                "R-tree read batch size must be in [4 KiB, 16 MiB].");
        readBatchBytes = (int) batchBytes;
        readFileConcurrency = options.get(RTreeIndexOptions.READ_FILE_CONCURRENCY);
        checkArgument(readFileConcurrency > 0, "R-tree read file concurrency must be positive.");
        readContext = new RTreeIndexReadContext(cacheBytes, readFileConcurrency);
    }

    @Override
    public RTreeIndexWriter createWriter(GlobalIndexFileWriter fileWriter) {
        return new RTreeIndexWriter(fileWriter, pageSize, false);
    }

    @Override
    public GlobalIndexKeyExtractor keyExtractor() {
        return new RTreeIndexKeyExtractor();
    }

    @Override
    public RTreeIndexWriter createSortedWriter(GlobalIndexFileWriter fileWriter) {
        return new RTreeIndexWriter(fileWriter, pageSize, true);
    }

    @Override
    public GlobalIndexReader createReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> files,
            long totalRowCount,
            @Nullable List<Range> rowRanges,
            ExecutorService executor) {
        checkArgument(totalRowCount >= 0, "R-tree total row count must be non-negative.");
        checkArgument(
                !files.isEmpty() || totalRowCount == 0,
                "R-tree index files are missing for %s source rows.",
                totalRowCount);
        return new LazyFilteredRTreeReader(
                field,
                fileReader,
                files,
                totalRowCount,
                rowRanges,
                executor,
                readContext,
                readBatchBytes,
                readFileConcurrency);
    }
}
