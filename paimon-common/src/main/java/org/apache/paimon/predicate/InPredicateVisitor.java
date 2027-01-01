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

package org.apache.paimon.predicate;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** A utils to handle {@link Predicate}. */
public class InPredicateVisitor {

    /**
     * Extracts non-null lookup keys from an IN predicate. A null literal cannot match any row.
     *
     * @param predicate CompoundPredicate to traverse handle
     * @param leafName LeafPredicate name
     */
    public static Optional<List<Object>> extractInElements(Predicate predicate, String leafName) {
        if (!(predicate instanceof CompoundPredicate)) {
            return Optional.empty();
        }

        CompoundPredicate compoundPredicate = (CompoundPredicate) predicate;
        // System tables may emit one row per lookup key.
        Set<Object> leafValues = new LinkedHashSet<>();
        List<Predicate> children = compoundPredicate.children();
        for (Predicate leaf : children) {
            if (leaf instanceof LeafPredicate
                    && (((LeafPredicate) leaf).function() instanceof Equal)
                    && leaf.visit(LeafPredicateExtractor.INSTANCE).get(leafName) != null) {
                Object literal = ((LeafPredicate) leaf).literals().get(0);
                if (literal != null) {
                    leafValues.add(literal);
                }
            } else {
                return Optional.empty();
            }
        }
        return Optional.of(new ArrayList<>(leafValues));
    }
}
