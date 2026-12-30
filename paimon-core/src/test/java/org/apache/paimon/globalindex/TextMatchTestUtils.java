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

package org.apache.paimon.globalindex;

import org.apache.paimon.globalindex.btree.BTreeGlobalIndexerFactory;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.predicate.TextMatch;

import org.mockito.MockedStatic;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** A scoped full-text provider for core tests without registering a competing SPI. */
public class TextMatchTestUtils {

    public static final String SIMPLE = "{\"tokenizer\":\"simple\"}";
    public static final String RAW = "{\"tokenizer\":\"raw\"}";

    public static IndexFileMeta textFile(
            String name, int field, long from, long to, String options) {
        return new IndexFileMeta(
                TextMatch.INDEX_TYPE,
                name,
                1,
                to - from + 1,
                new GlobalIndexMeta(
                        from, to, field, null, options.getBytes(StandardCharsets.UTF_8)),
                null);
    }

    public static GlobalIndexer mockTextIndex(
            MockedStatic<GlobalIndexerFactoryUtils> factories, GlobalIndexResult hits) {
        GlobalIndexerFactory factory = mock(GlobalIndexerFactory.class);
        factories
                .when(() -> GlobalIndexerFactoryUtils.load(TextMatch.INDEX_TYPE))
                .thenReturn(factory);
        factories
                .when(() -> GlobalIndexerFactoryUtils.load("btree"))
                .thenReturn(new BTreeGlobalIndexerFactory());
        factories
                .when(
                        () ->
                                GlobalIndexerFactoryUtils.selectFiles(
                                        any(), anyList(), any(), anyList()))
                .thenAnswer(call -> call.getArgument(3));
        when(factory.supportsTextMatch(any(), any()))
                .thenAnswer(
                        call ->
                                Arrays.equals(
                                        call.<GlobalIndexIOMeta>getArgument(0).metadata(),
                                        call.<String>getArgument(1)
                                                .getBytes(StandardCharsets.UTF_8)));
        GlobalIndexer indexer = mock(GlobalIndexer.class);
        when(factory.createForRead(anyList(), any())).thenReturn(indexer);
        GlobalIndexReader reader = mock(GlobalIndexReader.class, CALLS_REAL_METHODS);
        when(reader.visitGreaterOrEqual(any(), any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        when(reader.visitEqual(any(), any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        when(reader.visitTextMatch(any(), eq("lake"), anyBoolean(), any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.of(hits)));
        when(reader.visitTextMatch(any(), eq("nomatch"), anyBoolean(), any()))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                Optional.of(GlobalIndexResult.createEmpty())));
        when(indexer.createReader(any(), anyList(), anyLong(), any(), any(), any()))
                .thenReturn(reader);
        return indexer;
    }

    private TextMatchTestUtils() {}
}
