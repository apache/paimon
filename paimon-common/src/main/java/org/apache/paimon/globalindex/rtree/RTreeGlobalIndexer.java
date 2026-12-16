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

import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexKeyExtractor;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.SortedGlobalIndexer;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.utils.LazyField;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.IOException;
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
 * <p>Each build shard normalizes geometry envelope centers to its own bounds and sorts their
 * Hilbert keys locally. Each {@link RTreeIndexWriter} packs one file.
 */
public class RTreeGlobalIndexer implements SortedGlobalIndexer {

    private final DataField field;
    private final int pageSize;
    private final LazyField<GlobalIndexCache> localCache = new LazyField<>(GlobalIndexCache::new);

    public RTreeGlobalIndexer(DataField field, Options options) {
        checkArgument(
                field.type().is(DataTypeRoot.GEOMETRY),
                "R-tree index requires GEOMETRY, but field '%s' is %s.",
                field.name(),
                field.type());
        this.field = field;
        long blockBytes = options.get(RTreeIndexOptions.BLOCK_SIZE).getBytes();
        checkArgument(
                blockBytes >= RTreeIndexFile.pageBytes(2) && blockBytes <= Integer.MAX_VALUE,
                "R-tree block size must fit at least two entries and be representable as a signed 32-bit byte length.");
        pageSize =
                (int)
                        ((blockBytes - RTreeIndexFile.PAGE_OVERHEAD_BYTES)
                                / RTreeIndexFile.ENTRY_BYTES);
    }

    @Override
    public RTreeIndexWriter createWriter(GlobalIndexFileWriter fileWriter) throws IOException {
        return new RTreeIndexWriter(fileWriter, pageSize);
    }

    @Override
    public GlobalIndexKeyExtractor keyExtractor() {
        return new RTreeIndexKeyExtractor();
    }

    /** Extracts Hilbert keys from WKB or prepared envelopes on a 16-bit grid per axis. */
    public static GlobalIndexKeyExtractor normalizedKeyExtractor(BoundingBox shardBounds) {
        return new RTreeIndexKeyExtractor(shardBounds);
    }

    @Override
    public GlobalIndexReader createReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> files,
            long totalRowCount,
            @Nullable List<Range> rowRanges,
            ExecutorService executor) {
        return createReader(fileReader, files, totalRowCount, rowRanges, executor, null);
    }

    @Override
    public GlobalIndexReader createReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> files,
            long totalRowCount,
            @Nullable List<Range> rowRanges,
            ExecutorService executor,
            @Nullable GlobalIndexCache sharedCache) {
        return new LazyFilteredRTreeReader(
                field,
                fileReader,
                files,
                totalRowCount,
                rowRanges,
                executor,
                sharedCache == null ? localCache.get() : sharedCache);
    }
}
