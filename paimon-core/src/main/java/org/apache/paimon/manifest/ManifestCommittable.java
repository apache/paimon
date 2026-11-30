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

package org.apache.paimon.manifest;

import org.apache.paimon.RefreshState;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.utils.JsonSerdeUtil;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Manifest commit message. */
public class ManifestCommittable {

    /** Carries refresh state through the existing committable properties serialization. */
    public static final String REFRESH_STATE = "materialized-table.refresh-state";

    private final long identifier;
    @Nullable private final Long watermark;
    private final Map<String, String> properties;
    private final List<CommitMessage> commitMessages;

    public ManifestCommittable(long identifier) {
        this(identifier, null);
    }

    public ManifestCommittable(long identifier, @Nullable Long watermark) {
        this.identifier = identifier;
        this.watermark = watermark;
        this.commitMessages = new ArrayList<>();
        this.properties = new HashMap<>();
    }

    public ManifestCommittable(
            long identifier, @Nullable Long watermark, List<CommitMessage> commitMessages) {
        this(identifier, watermark, commitMessages, new HashMap<>());
    }

    public ManifestCommittable(
            long identifier,
            @Nullable Long watermark,
            List<CommitMessage> commitMessages,
            Map<String, String> properties) {
        this.identifier = identifier;
        this.watermark = watermark;
        this.commitMessages = commitMessages;
        this.properties = properties;
    }

    public void addFileCommittable(CommitMessage commitMessage) {
        commitMessages.add(commitMessage);
    }

    public void addProperty(String key, String value) {
        properties.put(key, value);
    }

    /** Attach refresh progress to the snapshot published by this committable. */
    public void setRefreshState(RefreshState refreshState) {
        addProperty(REFRESH_STATE, JsonSerdeUtil.toJson(refreshState));
    }

    public long identifier() {
        return identifier;
    }

    @Nullable
    public Long watermark() {
        return watermark;
    }

    public List<CommitMessage> fileCommittables() {
        return commitMessages;
    }

    public Map<String, String> properties() {
        return properties;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ManifestCommittable that = (ManifestCommittable) o;
        return Objects.equals(identifier, that.identifier)
                && Objects.equals(watermark, that.watermark)
                && Objects.equals(commitMessages, that.commitMessages)
                && Objects.equals(properties, that.properties);
    }

    @Override
    public int hashCode() {
        return Objects.hash(identifier, watermark, commitMessages, properties);
    }

    @Override
    public String toString() {
        return String.format(
                "ManifestCommittable {"
                        + "identifier = %s, "
                        + "watermark = %s, "
                        + "commitMessages = %s, "
                        + "properties = %s}",
                identifier, watermark, commitMessages, properties);
    }
}
