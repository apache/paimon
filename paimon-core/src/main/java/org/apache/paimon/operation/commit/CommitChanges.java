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

package org.apache.paimon.operation.commit;

import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/** Commit changes. */
public class CommitChanges {

    public final List<ManifestEntry> tableFiles;
    public final List<ManifestEntry> changelogFiles;
    public final List<IndexManifestEntry> indexFiles;

    // Coordinates of the same staged index files immediately before each reassignment.
    final NavigableMap<Long, List<IndexManifestEntry>> indexesBeforeReassignment;

    public CommitChanges(
            List<ManifestEntry> tableFiles,
            List<ManifestEntry> changelogFiles,
            List<IndexManifestEntry> indexFiles) {
        this(tableFiles, changelogFiles, indexFiles, Collections.emptyNavigableMap());
    }

    CommitChanges(
            List<ManifestEntry> tableFiles,
            List<ManifestEntry> changelogFiles,
            List<IndexManifestEntry> indexFiles,
            NavigableMap<Long, List<IndexManifestEntry>> history) {
        this.indexesBeforeReassignment = history;
        this.tableFiles = tableFiles;
        this.changelogFiles = changelogFiles;
        this.indexFiles = indexFiles;
    }

    CommitChanges reassign(
            long snapshot, List<ManifestEntry> files, List<IndexManifestEntry> indexes) {
        NavigableMap<Long, List<IndexManifestEntry>> history =
                new TreeMap<>(indexesBeforeReassignment);
        history.put(snapshot, indexFiles);
        return new CommitChanges(files, changelogFiles, indexes, history);
    }

    List<IndexManifestEntry> indexesAt(long snapshot) {
        Map.Entry<Long, List<IndexManifestEntry>> next =
                indexesBeforeReassignment.higherEntry(snapshot);
        return next == null ? indexFiles : next.getValue();
    }
}
