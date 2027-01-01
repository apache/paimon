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

package org.apache.paimon.data;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

/** Emits access events for identified BLOB values. */
public final class BlobAccessLogger {

    private static final Logger LOG = LoggerFactory.getLogger(BlobAccessLogger.class);

    private BlobAccessLogger() {}

    public static boolean isEnabled() {
        return LOG.isTraceEnabled();
    }

    static void logDescriptor(@Nullable BlobViewStruct reference) {
        log("DESCRIPTOR_ACCESS", reference);
    }

    public static void logContent(@Nullable BlobViewStruct reference) {
        log("CONTENT_ACCESS", reference);
    }

    private static void log(String event, @Nullable BlobViewStruct reference) {
        if (reference != null && isEnabled()) {
            LOG.trace(
                    "event={} source_table={} field_id={} row_id={}",
                    event,
                    reference.identifier().getFullName().replace("\r", "%0D").replace("\n", "%0A"),
                    reference.fieldId(),
                    reference.rowId());
        }
    }
}
