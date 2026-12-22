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

package org.apache.paimon.fulltext.index;

import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.GlobalIndexerFactory;
import org.apache.paimon.index.fulltext.FullTextIndexReader;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.TextMatch;
import org.apache.paimon.types.DataField;

import java.util.List;

/** Factory for creating native full-text index. */
public class NativeFullTextGlobalIndexerFactory implements GlobalIndexerFactory {

    public static final String IDENTIFIER = TextMatch.INDEX_TYPE;

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public boolean supportsFullTextSearch() {
        return true;
    }

    @Override
    public boolean matchesText(String text, String query, boolean all, String options) {
        return FullTextIndexReader.matches(text, query, all, options);
    }

    @Override
    public boolean supportsTextMatch(GlobalIndexIOMeta file, String options) {
        return NativeFullTextIndexOptions.matches(file.metadata(), options);
    }

    @Override
    public GlobalIndexer create(List<DataField> indexFields, Options options) {
        if (indexFields.size() != 1) {
            throw new UnsupportedOperationException(
                    "Index type '" + identifier() + "' requires exactly one index field.");
        }
        return new NativeFullTextGlobalIndexer(
                new NativeFullTextIndexOptions(
                        options.removePrefix(NativeFullTextIndexOptions.FULL_TEXT_PREFIX).toMap()));
    }
}
