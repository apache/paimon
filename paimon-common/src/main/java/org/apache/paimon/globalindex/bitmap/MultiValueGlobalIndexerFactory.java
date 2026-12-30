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

package org.apache.paimon.globalindex.bitmap;

import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.GlobalIndexerFactory;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.ArrayContains;
import org.apache.paimon.predicate.ArrayContainsAll;
import org.apache.paimon.predicate.ArrayFieldTransform;
import org.apache.paimon.predicate.ArraysOverlap;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.types.DataField;

import java.util.List;

/** Factory for bitmap-backed multivalue indexes on array columns. */
public class MultiValueGlobalIndexerFactory implements GlobalIndexerFactory {

    public static final String IDENTIFIER = "multivalue";

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public GlobalIndexer createForRead(List<DataField> indexFields, Options options) {
        return new MultiValueGlobalIndexer(
                singleField(indexFields),
                GlobalIndexer.resolveOptions(identifier(), indexFields, options),
                true);
    }

    @Override
    public GlobalIndexer create(List<DataField> indexFields, Options options) {
        return new MultiValueGlobalIndexer(singleField(indexFields), options);
    }

    static boolean supportsArrayField(LeafPredicate leaf) {
        return leaf.transform() instanceof ArrayFieldTransform
                && (leaf.function() instanceof ArrayContains
                        || leaf.function() instanceof ArraysOverlap
                        || (leaf.function() instanceof ArrayContainsAll
                                && !leaf.literals().isEmpty()));
    }

    /** A shard covers the predicate only if every file indexes the requested child. */
    public static boolean canEvaluateArrayField(LeafPredicate leaf, List<GlobalIndexIOMeta> files) {
        if (files.isEmpty() || !supportsArrayField(leaf)) {
            return false;
        }
        int fieldId = ((ArrayFieldTransform) leaf.transform()).fieldId();
        return files.stream()
                .allMatch(file -> MultiValueIndexFileMeta.containsChild(file.metadata(), fieldId));
    }

    private DataField singleField(List<DataField> indexFields) {
        if (indexFields.size() != 1) {
            throw new UnsupportedOperationException(
                    "Index type '" + identifier() + "' requires exactly one index field.");
        }
        return indexFields.get(0);
    }
}
