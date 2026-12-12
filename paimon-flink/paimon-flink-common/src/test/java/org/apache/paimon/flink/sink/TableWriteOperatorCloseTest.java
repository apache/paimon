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

package org.apache.paimon.flink.sink;

import org.apache.paimon.compact.CompactionExecutionException;
import org.apache.paimon.flink.utils.CompactionWriteCleanup;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.ExceptionUtils;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.testutils.MockEnvironment;
import org.apache.flink.runtime.operators.testutils.MockEnvironmentBuilder;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests which writer close failures may be handled during Flink task teardown. */
class TableWriteOperatorCloseTest {

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true"})
    void compactionIoFailureOnClose(boolean failing, boolean canceled) throws Exception {
        CompactionExecutionException failure =
                compactionFailure(new RuntimeException(new IOException("compaction read failed")));
        Throwable thrown = closeWithFailure(failing, canceled, failure);
        if (failing || canceled) {
            assertThat(thrown).isNull();
        } else {
            assertThat(thrown).isSameAs(failure);
        }
    }

    @Test
    void multipleCompactionIoFailuresOnClose() throws Exception {
        CompactionExecutionException failure =
                compactionFailure(new IOException("first bucket failed"));
        failure.addSuppressed(compactionFailure(new IOException("second bucket failed")));

        assertThat(closeWithFailure(true, false, failure)).isNull();
    }

    @Test
    void unrelatedCloseFailureStillPropagates() throws Exception {
        IOException failure = new IOException("writer cleanup failed");

        assertThat(closeWithFailure(true, false, failure)).isSameAs(failure);
    }

    @Test
    void compactionFailureWithUnrelatedCleanupFailureStillPropagates() throws Exception {
        CompactionExecutionException failure =
                compactionFailure(new IOException("compaction read failed"));
        failure.addSuppressed(new IOException("rewriter cleanup failed"));

        assertThat(closeWithFailure(true, false, failure)).isSameAs(failure);
    }

    @Test
    void nonIoCompactionFailureStillPropagates() throws Exception {
        CompactionExecutionException failure =
                compactionFailure(new IllegalStateException("compaction bug"));

        assertThat(closeWithFailure(true, false, failure)).isSameAs(failure);
    }

    @Test
    void compactionErrorStillPropagates() throws Exception {
        CompactionExecutionException failure =
                compactionFailure(new AssertionError(new IOException("compaction read failed")));

        assertThat(closeWithFailure(true, false, failure)).isSameAs(failure);
    }

    @ParameterizedTest
    @CsvSource({"true,false", "false,true"})
    void errorSuppressedByInnerCauseStillPropagates(boolean failing, boolean canceled)
            throws Exception {
        IOException io = new IOException("compaction read failed");
        io.addSuppressed(new AssertionError("lookup reader close failed"));
        CompactionExecutionException failure = compactionFailure(new UncheckedIOException(io));

        assertThat(closeWithFailure(failing, canceled, failure)).isSameAs(failure);
    }

    @ParameterizedTest
    @CsvSource({"true,false", "false,true"})
    void nonIoCleanupFailureSuppressedByInnerCauseStillPropagates(boolean failing, boolean canceled)
            throws Exception {
        Exception cause =
                ExceptionUtils.firstOrSuppressed(
                        new IllegalStateException("rewriter cleanup failed"),
                        new IOException("compaction read failed"));
        CompactionExecutionException failure = compactionFailure(cause);

        assertThat(closeWithFailure(failing, canceled, failure)).isSameAs(failure);
    }

    @Test
    void ioCleanupFailureSuppressedByInnerCauseIsHandled() throws Exception {
        IOException cause = new IOException("compaction read failed");
        cause.addSuppressed(new IOException("rewriter close failed"));

        assertThat(closeWithFailure(true, false, compactionFailure(cause))).isNull();
    }

    @Test
    void cyclicCauseWithoutIoStillPropagates() throws Exception {
        IllegalStateException cause = new IllegalStateException("compaction bug");
        cause.initCause(new IllegalStateException(cause));
        CompactionExecutionException failure = compactionFailure(cause);

        assertThat(closeWithFailure(true, false, failure)).isSameAs(failure);
    }

    @Test
    void missingTaskStillPropagatesOriginalFailure() {
        CompactionExecutionException failure =
                compactionFailure(new IOException("compaction read failed"));

        assertThat(
                        catchThrowable(
                                () ->
                                        CompactionWriteCleanup.close(
                                                null,
                                                () -> {
                                                    throw failure;
                                                })))
                .isSameAs(failure);
    }

    private static CompactionExecutionException compactionFailure(Throwable cause) {
        return new CompactionExecutionException(new ExecutionException(cause));
    }

    @SuppressWarnings("unchecked")
    private static Throwable closeWithFailure(boolean failing, boolean canceled, Exception failure)
            throws Exception {
        try (MockEnvironment environment = new MockEnvironmentBuilder().build()) {
            StreamTask<?, ?> task = mock(StreamTask.class);
            when(task.getEnvironment()).thenReturn(environment);
            when(task.getUserCodeClassLoader())
                    .thenReturn(TableWriteOperatorCloseTest.class.getClassLoader());
            when(task.isFailing()).thenReturn(failing);
            when(task.isCanceled()).thenReturn(canceled);

            StreamConfig config = new StreamConfig(new Configuration());
            config.setOperatorID(new OperatorID());
            StreamOperatorParameters<Committable> parameters = mock(StreamOperatorParameters.class);
            doReturn(task).when(parameters).getContainingTask();
            when(parameters.getStreamConfig()).thenReturn(config);

            FileStoreTable table = mock(FileStoreTable.class);
            when(table.options()).thenReturn(Collections.emptyMap());
            RowDataStoreWriteOperator operator =
                    new RowDataStoreWriteOperator(parameters, table, null, "test");
            operator.write = mock(StoreSinkWrite.class);
            doThrow(failure).when(operator.write).close();
            return catchThrowable(operator::close);
        }
    }
}
