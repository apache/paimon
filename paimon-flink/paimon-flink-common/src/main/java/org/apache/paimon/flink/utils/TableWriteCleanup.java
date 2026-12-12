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

package org.apache.paimon.flink.utils;

import org.apache.paimon.utils.IOUtils;

import org.apache.flink.streaming.runtime.tasks.StreamTask;

import javax.annotation.Nullable;

/** Closes Flink's table writers while preserving the outcome of a failing or canceled task. */
public final class TableWriteCleanup {

    private TableWriteCleanup() {}

    public static void close(@Nullable StreamTask<?, ?> task, AutoCloseable write)
            throws Exception {
        // Flink treats exceptions during failed-task cleanup as fatal to the TaskExecutor.
        if (task != null && (task.isFailing() || task.isCanceled())) {
            IOUtils.closeQuietly(write);
        } else {
            write.close();
        }
    }
}
