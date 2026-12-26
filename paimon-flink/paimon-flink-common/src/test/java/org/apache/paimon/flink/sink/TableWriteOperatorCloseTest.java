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

import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.memory.HeapMemorySegmentPool;
import org.apache.paimon.memory.MemoryPoolFactory;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.TableWriteImpl;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.io.disk.iomanager.IOManager;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.testutils.MockEnvironment;
import org.apache.flink.runtime.operators.testutils.MockEnvironmentBuilder;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Collections;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests which writer close failures may be handled during Flink task teardown. */
class TableWriteOperatorCloseTest {

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true"})
    void wrappedConfigurationFailureFollowsTaskState(boolean failing, boolean canceled)
            throws Exception {
        Exception failure =
                new ExecutionException(
                        new IOException(new IllegalArgumentException("read.batch-size")));
        Throwable thrown = closeWithFailure(failing, canceled, failure);
        if (failing || canceled) {
            assertThat(thrown).isNull();
        } else {
            assertThat(thrown).isSameAs(failure);
        }
    }

    @Test
    void writerCloseExceptionDuringFailedTaskIsHandled() throws Exception {
        Exception failure = new IllegalStateException("writer cleanup failed");

        assertThat(closeWithFailure(true, false, failure)).isNull();
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true"})
    void writerCloseErrorFollowsTaskState(boolean failing, boolean canceled) throws Exception {
        Error failure = new AssertionError("writer cleanup failed");
        Throwable thrown = closeWithFailure(failing, canceled, failure);
        if (failing || canceled) {
            assertThat(thrown).isNull();
        } else {
            assertThat(thrown).isSameAs(failure);
        }
    }

    @Test
    void spillDirectoryIsRemovedWhenWriterCloseThrowsError(@TempDir Path tempDir) throws Exception {
        IOManager ioManager = mock(IOManager.class);
        when(ioManager.getSpillingDirectoriesPaths()).thenReturn(new String[] {tempDir.toString()});
        StoreSinkWriteState state = mock(StoreSinkWriteState.class);
        TableWriteImpl<?> tableWrite = mock(TableWriteImpl.class, RETURNS_SELF);
        AssertionError failure = new AssertionError("writer close failed");
        doThrow(failure).when(tableWrite).close();

        StoreSinkWriteImpl write =
                new StoreSinkWriteImpl(
                        mock(FileStoreTable.class),
                        "test",
                        state,
                        ioManager,
                        false,
                        false,
                        true,
                        new MemoryPoolFactory(new HeapMemorySegmentPool(1024, 1024)),
                        null,
                        (table, commitUser, writeId) -> tableWrite);
        ArgumentCaptor<IOManagerImpl> paimonIOManager =
                ArgumentCaptor.forClass(IOManagerImpl.class);
        verify(tableWrite).withIOManager(paimonIOManager.capture());
        File spillDirectory = paimonIOManager.getValue().getSpillingDirectories()[0];
        assertThat(spillDirectory).isDirectory();

        assertThatThrownBy(write::close).isSameAs(failure);
        assertThat(spillDirectory).doesNotExist();
    }

    @SuppressWarnings("unchecked")
    private static Throwable closeWithFailure(boolean failing, boolean canceled, Throwable failure)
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
