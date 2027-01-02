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

import org.apache.paimon.fileindex.FileIndexer;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.types.DataField;

import java.util.List;

/** File index factory to construct {@link FileIndexer}. */
public interface GlobalIndexerFactory {

    String identifier();

    default boolean supportsFullTextSearch() {
        return false;
    }

    /** Evaluate a term predicate on a row with the same analyzer as the full-text writer. */
    default boolean matchesText(String text, String query, boolean all, String options) {
        throw new UnsupportedOperationException(
                "Index type '" + identifier() + "' does not support text matching.");
    }

    /** Whether a file can answer term predicates exactly with the given analysis options. */
    default boolean supportsTextMatch(GlobalIndexIOMeta file, String options) {
        return false;
    }

    /**
     * Select index files using metadata only. Implementations must retain every file that may
     * match; the default keeps all files when no safe pruning is available.
     */
    default List<GlobalIndexIOMeta> selectFiles(
            List<DataField> indexFields, Predicate predicate, List<GlobalIndexIOMeta> files) {
        return files;
    }

    /** Creates an indexer for existing files. Implementations can use persisted build settings. */
    default GlobalIndexer createForRead(List<DataField> indexFields, Options tableOptions) {
        return create(
                indexFields, GlobalIndexer.resolveOptions(identifier(), indexFields, tableOptions));
    }

    /** Creates an indexer over a non-empty list of columns in index order. */
    GlobalIndexer create(List<DataField> indexFields, Options options);
}
