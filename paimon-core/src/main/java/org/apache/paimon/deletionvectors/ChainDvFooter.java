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

package org.apache.paimon.deletionvectors;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Immutable self-describing chain DV directory and dependency fingerprint. */
public final class ChainDvFooter {
    private final byte version;
    private final byte serializerId;
    private final byte compressionId;
    private final List<ChainDvDirectoryEntry> entries;
    private final Set<ChainDvFileKey> fullyDeletedFiles;
    private final ChainDvDependencyFingerprint dependencyFingerprint;
    private final Map<ChainDvFileKey, ChainDvDirectoryEntry> byKey;

    public ChainDvFooter(
            byte version,
            byte serializerId,
            byte compressionId,
            List<ChainDvDirectoryEntry> entries,
            ChainDvDependencyFingerprint dependencyFingerprint) {
        this.version = version;
        this.serializerId = serializerId;
        this.compressionId = compressionId;
        this.entries = Collections.unmodifiableList(new ArrayList<>(entries));
        Set<ChainDvFileKey> fullyDeleted = new LinkedHashSet<>();
        this.dependencyFingerprint = java.util.Objects.requireNonNull(dependencyFingerprint);
        this.byKey = new LinkedHashMap<>();
        for (ChainDvDirectoryEntry entry : entries) {
            checkArgument(byKey.put(entry.key(), entry) == null, "Duplicate chain DV key");
            if (entry.fullyDeleted()) {
                fullyDeleted.add(entry.key());
            }
        }
        this.fullyDeletedFiles = Collections.unmodifiableSet(fullyDeleted);
    }

    public byte version() {
        return version;
    }

    public byte serializerId() {
        return serializerId;
    }

    public byte compressionId() {
        return compressionId;
    }

    public List<ChainDvDirectoryEntry> entries() {
        return entries;
    }

    public Set<ChainDvFileKey> fullyDeletedFiles() {
        return fullyDeletedFiles;
    }

    public ChainDvDependencyFingerprint dependencyFingerprint() {
        return dependencyFingerprint;
    }

    public Optional<ChainDvDirectoryEntry> entry(ChainDvFileKey key) {
        return Optional.ofNullable(byKey.get(key));
    }

    public boolean isFullyDeleted(ChainDvFileKey key) {
        return fullyDeletedFiles.contains(key);
    }
}
