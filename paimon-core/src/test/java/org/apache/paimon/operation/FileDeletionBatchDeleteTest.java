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

package org.apache.paimon.operation;

import org.apache.paimon.Snapshot;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.stats.StatsFileHandler;
import org.apache.paimon.utils.FileStorePathFactory;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/** Tests for batched file deletion in {@link FileDeletionBase}. */
public class FileDeletionBatchDeleteTest {

    @Test
    public void testCleanDataFilesUsesBatchedDeletionWhenSupported() {
        RecordingFileIO fileIO = new RecordingFileIO(true);
        TestFileDeletion deletion = createDeletion(fileIO);

        List<Path> paths = new ArrayList<>();
        for (int i = 0; i < 2500; i++) {
            paths.add(new Path("oss://bucket/table/dt=2026-01-01/bucket-0/data-" + i + ".parquet"));
        }
        // Duplicate entry must be deduplicated before chunking.
        paths.add(paths.get(0));

        deletion.cleanDataFiles(paths);

        assertThat(fileIO.singleDeletes).isEmpty();
        assertThat(fileIO.batchDeletes).hasSize(3);
        List<Integer> batchSizes = new ArrayList<>();
        List<Path> allDeleted = new ArrayList<>();
        for (List<Path> batch : fileIO.batchDeletes) {
            batchSizes.add(batch.size());
            allDeleted.addAll(batch);
        }
        assertThat(batchSizes).containsExactlyInAnyOrder(1000, 1000, 500);
        assertThat(allDeleted).hasSize(2500).doesNotHaveDuplicates();
    }

    @Test
    public void testCleanDataFilesFallsBackToSingleDeleteWhenUnsupportedOrSingleton() {
        RecordingFileIO unsupported = new RecordingFileIO(false);
        TestFileDeletion deletionUnsupported = createDeletion(unsupported);
        List<Path> twoFiles =
                Arrays.asList(
                        new Path("hdfs://ns/table/bucket-0/data-1.parquet"),
                        new Path("hdfs://ns/table/bucket-0/data-2.parquet"));

        deletionUnsupported.cleanDataFiles(twoFiles);

        assertThat(unsupported.batchDeletes).isEmpty();
        assertThat(unsupported.singleDeletes).containsExactlyInAnyOrderElementsOf(twoFiles);

        RecordingFileIO supported = new RecordingFileIO(true);
        TestFileDeletion deletionSupported = createDeletion(supported);
        Path onlyOne = new Path("oss://bucket/table/bucket-0/data-1.parquet");

        deletionSupported.cleanDataFiles(Collections.singletonList(onlyOne));

        assertThat(supported.batchDeletes).isEmpty();
        assertThat(supported.singleDeletes).containsExactly(onlyOne);
    }

    private static TestFileDeletion createDeletion(FileIO fileIO) {
        return new TestFileDeletion(
                fileIO,
                mock(FileStorePathFactory.class),
                mock(ManifestFile.class),
                mock(ManifestList.class),
                mock(IndexFileHandler.class),
                mock(StatsFileHandler.class));
    }

    private static class TestFileDeletion extends FileDeletionBase<Snapshot> {

        private TestFileDeletion(
                FileIO fileIO,
                FileStorePathFactory pathFactory,
                ManifestFile manifestFile,
                ManifestList manifestList,
                IndexFileHandler indexFileHandler,
                StatsFileHandler statsFileHandler) {
            super(
                    fileIO,
                    pathFactory,
                    manifestFile,
                    manifestList,
                    indexFileHandler,
                    statsFileHandler,
                    false,
                    2,
                    null);
        }

        @Override
        public void cleanDeletedDataFiles(
                Snapshot snapshot,
                java.util.function.Predicate<org.apache.paimon.manifest.ExpireFileEntry> skipper) {}

        @Override
        public void cleanUnusedManifests(Snapshot taggedSnapshot, Set<String> skippingSet) {}
    }

    private static class RecordingFileIO extends LocalFileIO {

        private final boolean batchSupported;
        private final List<Path> singleDeletes = new CopyOnWriteArrayList<>();
        private final List<List<Path>> batchDeletes = new CopyOnWriteArrayList<>();

        private RecordingFileIO(boolean batchSupported) {
            this.batchSupported = batchSupported;
        }

        @Override
        public boolean supportsBatchDelete(Path path) {
            return batchSupported;
        }

        @Override
        public void deleteQuietly(Path file) {
            singleDeletes.add(file);
        }

        @Override
        public void deleteFilesQuietly(List<Path> files) {
            batchDeletes.add(new ArrayList<>(files));
        }
    }
}
