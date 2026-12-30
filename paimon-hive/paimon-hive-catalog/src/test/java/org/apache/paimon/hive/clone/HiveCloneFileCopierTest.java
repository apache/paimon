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

package org.apache.paimon.hive.clone;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.IOUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link HiveCloneFileCopier}. */
public class HiveCloneFileCopierTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    public void testMetadataIsOfTheCopiedFile() throws Exception {
        FileStoreTable source = createTable();
        FileStoreTable target = createTable();
        Path copied = writeRow(source, 1);
        Path replacement = writeRow(source, 2);

        // a writer of Hive replaces the file after the copier has opened it
        DataFileMeta meta =
                new HiveCloneFileCopier(new ReplacingFileIO(copied, replacement), target)
                        .copy(BinaryRow.EMPTY_ROW, copied, "parquet");
        HiveCloneUtils.commitFiles(
                target,
                Collections.singletonMap(BinaryRow.EMPTY_ROW, Collections.singletonList(meta)));

        // the statistics must not prune the copied row 1
        assertThat(readIds(target, new PredicateBuilder(target.rowType()).equal(0, 1)))
                .containsExactly(1);
    }

    private FileStoreTable createTable() throws Exception {
        Path path = new Path(tempDir.resolve(UUID.randomUUID().toString()).toUri());
        TableSchema schema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(LocalFileIO.create(), path),
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .option(CoreOptions.BUCKET.key(), "-1")
                                .option(CoreOptions.FILE_FORMAT.key(), "parquet")
                                .build());
        return FileStoreTableFactory.create(LocalFileIO.create(), path, schema);
    }

    /** Writes a Parquet file with one row and returns its path. */
    private static Path writeRow(FileStoreTable table, int id) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(id));
            List<CommitMessage> messages = write.prepareCommit();
            commit.commit(messages);
            DataFileMeta file =
                    ((CommitMessageImpl) messages.get(0)).newFilesIncrement().newFiles().get(0);
            return table.store()
                    .pathFactory()
                    .createDataFilePathFactory(BinaryRow.EMPTY_ROW, 0)
                    .toPath(file);
        }
    }

    private static List<Integer> readIds(FileStoreTable table, Predicate filter) throws Exception {
        ReadBuilder builder = table.newReadBuilder().withFilter(filter);
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().createReader(builder.newScan().plan())) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        return ids;
    }

    /** Replaces a file with another one when it is opened for the first time. */
    private static class ReplacingFileIO extends LocalFileIO {

        private final Path file;
        private final Path replacement;
        private boolean replaced;

        private ReplacingFileIO(Path file, Path replacement) {
            this.file = file;
            this.replacement = replacement;
        }

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            // the stream keeps reading the file as it was, and later opens read the replacement
            SeekableInputStream in = super.newInputStream(path);
            if (path.equals(file) && !replaced) {
                replaced = true;
                delete(file, false);
                try (InputStream from = super.newInputStream(replacement);
                        OutputStream to = newOutputStream(file, false)) {
                    IOUtils.copyBytes(from, to, IOUtils.BLOCKSIZE, false);
                }
            }
            return in;
        }
    }
}
