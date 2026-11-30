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

package org.apache.paimon.utils;

import org.apache.paimon.Snapshot;
import org.apache.paimon.table.Instant;

import java.io.IOException;
import java.io.Serializable;
import java.util.Optional;

/** Loads snapshots from a catalog that manages snapshot versions. */
public interface SnapshotLoader extends Serializable {

    Optional<Snapshot> load() throws IOException;

    /** Returns the requested snapshot, or empty if the loader cannot supply it. */
    default Optional<Snapshot> load(long snapshotId) throws IOException {
        return Optional.empty();
    }

    void rollback(Instant instant) throws IOException;

    SnapshotLoader copyWithBranch(String branch);
}
