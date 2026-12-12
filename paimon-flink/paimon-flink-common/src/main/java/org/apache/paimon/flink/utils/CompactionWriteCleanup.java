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

import org.apache.paimon.compact.CompactionExecutionException;

import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/** Closes Flink's table writers while preserving the outcome of a failing or canceled task. */
public final class CompactionWriteCleanup {

    private static final Logger LOG = LoggerFactory.getLogger(CompactionWriteCleanup.class);

    private CompactionWriteCleanup() {}

    public static void close(@Nullable StreamTask<?, ?> task, AutoCloseable write)
            throws Exception {
        try {
            write.close();
        } catch (CompactionExecutionException e) {
            if (task == null
                    || (!task.isFailing() && !task.isCanceled())
                    || containsError(e, newIdentitySet())
                    || !onlyCompactionIoFailures(e, newIdentitySet())) {
                throw e;
            }
            // Flink treats exceptions during failed-task cleanup as fatal to the TaskExecutor.
            LOG.warn(
                    "Compaction failed while closing the writer of a failing or canceled task.", e);
        }
    }

    private static boolean onlyCompactionIoFailures(Throwable failure, Set<Throwable> visited) {
        if (!visited.add(failure)) {
            return true;
        }
        if (!(failure instanceof CompactionExecutionException)
                || !hasIoCause(failure)
                || !hasOnlyIoSuppressedFailures(failure.getCause(), newIdentitySet())) {
            return false;
        }
        for (Throwable suppressed : failure.getSuppressed()) {
            if (!onlyCompactionIoFailures(suppressed, visited)) {
                return false;
            }
        }
        return true;
    }

    private static boolean hasOnlyIoSuppressedFailures(
            @Nullable Throwable failure, Set<Throwable> visited) {
        for (Throwable cause = failure;
                cause != null && visited.add(cause);
                cause = cause.getCause()) {
            for (Throwable suppressed : cause.getSuppressed()) {
                if (!hasIoCause(suppressed) || !hasOnlyIoSuppressedFailures(suppressed, visited)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean hasIoCause(Throwable failure) {
        Set<Throwable> visited = newIdentitySet();
        for (Throwable cause = failure;
                cause != null && visited.add(cause);
                cause = cause.getCause()) {
            if (cause instanceof IOException) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsError(@Nullable Throwable failure, Set<Throwable> visited) {
        if (failure == null || !visited.add(failure)) {
            return false;
        }
        if (failure instanceof Error || containsError(failure.getCause(), visited)) {
            return true;
        }
        for (Throwable suppressed : failure.getSuppressed()) {
            if (containsError(suppressed, visited)) {
                return true;
            }
        }
        return false;
    }

    private static Set<Throwable> newIdentitySet() {
        return Collections.newSetFromMap(new IdentityHashMap<>());
    }
}
