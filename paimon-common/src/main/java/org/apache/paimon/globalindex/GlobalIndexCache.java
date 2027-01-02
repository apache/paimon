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

import org.apache.paimon.globalindex.rtree.RTreePageLoads;
import org.apache.paimon.io.cache.FileReadCache;
import org.apache.paimon.utils.LazyField;

import org.apache.paimon.shade.guava30.com.google.common.collect.Interner;
import org.apache.paimon.shade.guava30.com.google.common.collect.Interners;

import static org.apache.paimon.options.CatalogOptions.CACHE_GLOBAL_INDEX_CONTENT_MAX_SIZE;
import static org.apache.paimon.options.CatalogOptions.CACHE_GLOBAL_INDEX_METADATA_MAX_SIZE;

/** Independent metadata and content caches shared by readers in a catalog or one indexer. */
public final class GlobalIndexCache {

    private final FileReadCache metadata;
    private final FileReadCache content;
    private final LazyField<Interner<FileReadCache.Key<?>>> fmPageLocks =
            new LazyField<>(Interners::newWeakInterner);
    private final LazyField<RTreePageLoads> rtreePageLoads = new LazyField<>(RTreePageLoads::new);

    /** Use the catalog defaults for an indexer without a shared catalog cache. */
    public GlobalIndexCache() {
        this(
                CACHE_GLOBAL_INDEX_METADATA_MAX_SIZE.defaultValue().getBytes(),
                CACHE_GLOBAL_INDEX_CONTENT_MAX_SIZE.defaultValue().getBytes());
    }

    public GlobalIndexCache(long metadataBytes, long contentBytes) {
        this.metadata = new FileReadCache(metadataBytes);
        this.content = new FileReadCache(contentBytes);
    }

    public FileReadCache metadata() {
        return metadata;
    }

    public FileReadCache content() {
        return content;
    }

    /** Share outstanding R-tree reads within this cache only. */
    public RTreePageLoads rtreePageLoads() {
        return rtreePageLoads.get();
    }

    /** Coordinate demand reads across scans, even when they have separate FM directories. */
    public Object fmPageLock(FileReadCache.Key<?> firstBlock) {
        return fmPageLocks.get().intern(firstBlock);
    }
}
