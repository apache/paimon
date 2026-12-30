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

package org.apache.paimon.spark.procedure;

import org.apache.paimon.data.serializer.VersionedSerializer;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.utils.FunctionWithException;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Batch execution and serialization shared by Spark compaction jobs. */
final class CompactTaskUtils {

    private CompactTaskUtils() {}

    /** An empty plan may have more input, and the final plan may still have work. */
    static <T> void executeInBatches(Supplier<PlanResult<T>> planner, Consumer<List<T>> executor) {
        PlanResult<T> plan;
        do {
            plan = planner.get();
            if (!plan.tasks().isEmpty()) {
                executor.accept(plan.tasks());
            }
        } while (!plan.scanFinished());
    }

    static class PlanResult<T> {

        private final List<T> tasks;
        private final boolean scanFinished;

        PlanResult(List<T> tasks, boolean scanFinished) {
            this.tasks = tasks;
            this.scanFinished = scanFinished;
        }

        List<T> tasks() {
            return tasks;
        }

        boolean scanFinished() {
            return scanFinished;
        }
    }

    static <T> List<byte[]> serializeTasks(List<T> tasks, VersionedSerializer<T> serializer)
            throws IOException {
        List<byte[]> serialized = new ArrayList<>(tasks.size());
        for (T task : tasks) {
            serialized.add(serializer.serialize(task));
        }
        return serialized;
    }

    static <T> Iterator<byte[]> executePartition(
            Iterator<byte[]> tasks,
            VersionedSerializer<T> serializer,
            FunctionWithException<T, CommitMessage, Exception> compact)
            throws Exception {
        CommitMessageSerializer messageSerializer = new CommitMessageSerializer();
        List<byte[]> messages = new ArrayList<>();
        while (tasks.hasNext()) {
            T task = serializer.deserialize(serializer.getVersion(), tasks.next());
            messages.add(messageSerializer.serialize(compact.apply(task)));
        }
        return messages.iterator();
    }

    static List<CommitMessage> deserializeCommitMessagesAndReleaseSerializedBytes(
            CommitMessageSerializer serializer, List<byte[]> serializedMessages)
            throws IOException {
        List<CommitMessage> messages = new ArrayList<>(serializedMessages.size());
        for (int i = 0; i < serializedMessages.size(); i++) {
            byte[] serializedMessage = serializedMessages.set(i, null);
            messages.add(serializer.deserialize(serializer.getVersion(), serializedMessage));
        }
        return messages;
    }
}
