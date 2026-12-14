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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.io.cache.CacheManager;
import org.apache.paimon.options.Options;
import org.apache.paimon.options.VectorIndexOptions;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.ExecutorService;

/** Abstract base class for global indexers. */
public interface GlobalIndexer {

    GlobalIndexWriter createWriter(GlobalIndexFileWriter fileWriter) throws IOException;

    /**
     * Creates a reader whose relative row IDs cover {@code [0, totalRowCount)}.
     *
     * <p>The complete row count lets an index implementation answer negative predicates by
     * complement, including for an empty shard. Local row ranges are optional pruning hints;
     * callers must still clip the returned candidates.
     */
    GlobalIndexReader createReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> files,
            long totalRowCount,
            @Nullable List<Range> rowRanges,
            ExecutorService executor);

    /**
     * Creates a reader whose file blocks may be kept in {@code sharedCache}, a cache shared beyond
     * this reader such as the catalog's global index cache. Indexes without a block cache ignore
     * it.
     */
    default GlobalIndexReader createReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> files,
            long totalRowCount,
            @Nullable List<Range> rowRanges,
            ExecutorService executor,
            @Nullable CacheManager sharedCache) {
        return createReader(fileReader, files, totalRowCount, rowRanges, executor);
    }

    static GlobalIndexer create(String type, List<DataField> indexFields, Options options) {
        return GlobalIndexerFactoryUtils.load(type)
                .create(indexFields, resolveOptions(type, indexFields, options));
    }

    /** Opens an indexer for reading existing files using the current table options. */
    static GlobalIndexer createForRead(
            String type, List<DataField> indexFields, Options tableOptions) {
        return GlobalIndexerFactoryUtils.load(type).createForRead(indexFields, tableOptions);
    }

    /** Resolve the same field and procedure options for build planning and plugin creation. */
    static Options resolveOptions(String type, List<DataField> indexFields, Options options) {
        if (indexFields.isEmpty()) {
            return options;
        }
        // The leading field owns the index; remaining fields are indexed payload columns.
        DataField field = indexFields.get(0);
        if (CoreOptions.isVectorIndexType(type)) {
            VectorIndexOptions resolved =
                    VectorIndexUtils.isMultiVector(field.type())
                            ? VectorIndexOptions.resolveConfigured(options, type, field.name())
                            : VectorIndexOptions.resolve(options, type, field.name());
            return resolved.options();
        }
        return new CoreOptions(options).globalIndexOptions(type, field.name());
    }
}
