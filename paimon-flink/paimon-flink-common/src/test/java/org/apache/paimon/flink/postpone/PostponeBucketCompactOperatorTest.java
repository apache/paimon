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

package org.apache.paimon.flink.postpone;

import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.TableWriteImpl;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

/** Tests spill cleanup for the postponed-bucket compactor. */
class PostponeBucketCompactOperatorTest {

    @Test
    void spillDirectoryIsRemovedWhenWriterCloseThrowsError(@TempDir Path tempDir) throws Exception {
        PostponeBucketCompactOperator operator =
                new PostponeBucketCompactOperator(mock(FileStoreTable.class), "test", 1L);
        TableWriteImpl<?> writer = mock(TableWriteImpl.class);
        AssertionError failure = new AssertionError("rewriter close failed");
        doThrow(failure).when(writer).close();

        try (IOManagerImpl ioManager = new IOManagerImpl(tempDir.toString())) {
            Path spillDirectory = ioManager.getSpillingDirectories()[0].toPath();
            assertThat(spillDirectory).isDirectory();

            Field writeField = PostponeBucketCompactOperator.class.getDeclaredField("write");
            writeField.setAccessible(true);
            writeField.set(operator, writer);
            Field ioManagerField =
                    PostponeBucketCompactOperator.class.getDeclaredField("ioManager");
            ioManagerField.setAccessible(true);
            ioManagerField.set(operator, ioManager);

            assertThatThrownBy(operator::close).isSameAs(failure);
            assertThat(spillDirectory).doesNotExist();
        }
    }
}
