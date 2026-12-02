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

import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.file.Path;

/** A global indexer whose normalized keys must be sorted before they are written. */
public interface SortedGlobalIndexer extends GlobalIndexer {

    /**
     * Defines how source values or projected tuples are normalized into the keys consumed by the
     * writer.
     */
    GlobalIndexKeyExtractor keyExtractor();

    /** Creates a file writer for already ordered, normalized keys. */
    default GlobalIndexWriter createSortedWriter(
            GlobalIndexFileWriter fileWriter, @Nullable Path spillDirectory, long spillLimit)
            throws IOException {
        return createWriter(fileWriter);
    }
}
