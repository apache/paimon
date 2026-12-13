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

package org.apache.paimon.globalindex.rtree;

import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.GlobalIndexerFactory;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.BBoxIntersects;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.IsNotNull;
import org.apache.paimon.predicate.IsNull;
import org.apache.paimon.predicate.LeafFunction;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;

import java.util.List;
import java.util.stream.Collectors;

/** Factory for the R-tree global index on one GEOMETRY column. */
public class RTreeGlobalIndexerFactory implements GlobalIndexerFactory {

    public static final String IDENTIFIER = "rtree";

    /** The predicates whose matches the R-tree can determine from its envelopes and null rows. */
    public static boolean canEvaluate(List<DataField> indexFields, Predicate predicate) {
        if (indexFields.size() != 1 || !(predicate instanceof LeafPredicate)) {
            return false;
        }
        LeafPredicate leaf = (LeafPredicate) predicate;
        LeafFunction function = leaf.function();
        DataField indexField = indexFields.get(0);
        return (function instanceof BBoxIntersects
                        || function instanceof IsNull
                        || function instanceof IsNotNull)
                && leaf.fieldRefOptional().filter(ref -> matchesField(indexField, ref)).isPresent();
    }

    static boolean matchesField(DataField indexField, FieldRef fieldRef) {
        return indexField.type().is(DataTypeRoot.GEOMETRY)
                && indexField.name().equals(fieldRef.name())
                && indexField.type().equalsIgnoreNullable(fieldRef.type());
    }

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public GlobalIndexer create(List<DataField> indexFields, Options options) {
        if (indexFields.size() != 1) {
            throw new UnsupportedOperationException("R-tree requires one GEOMETRY column.");
        }
        return new RTreeGlobalIndexer(indexFields.get(0), options);
    }

    @Override
    public List<GlobalIndexIOMeta> selectFiles(
            List<DataField> indexFields, Predicate predicate, List<GlobalIndexIOMeta> files) {
        if (!canEvaluate(indexFields, predicate)) {
            return files;
        }
        LeafPredicate leaf = (LeafPredicate) predicate;
        java.util.function.Predicate<RTreeIndexFile.Metadata> mayMatch;
        if (leaf.function() instanceof BBoxIntersects) {
            List<Object> bounds = leaf.literals();
            BoundingBox query =
                    BoundingBox.of(
                            (double) bounds.get(0), (double) bounds.get(1),
                            (double) bounds.get(2), (double) bounds.get(3));
            mayMatch = meta -> query.intersects(meta.bounds);
        } else if (leaf.function() instanceof IsNull) {
            mayMatch = meta -> meta.nulls > 0;
        } else {
            mayMatch = meta -> meta.nonNulls > 0;
        }
        List<GlobalIndexIOMeta> selected =
                files.stream()
                        .filter(
                                file ->
                                        mayMatch.test(
                                                RTreeIndexFile.Metadata.read(file, Long.MAX_VALUE)))
                        .collect(Collectors.toList());
        return selected.size() == files.size() ? files : selected;
    }
}
