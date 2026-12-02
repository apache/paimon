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

import org.apache.paimon.data.Decimal;
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.predicate.And;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.GreaterOrEqual;
import org.apache.paimon.predicate.GreaterThan;
import org.apache.paimon.predicate.LeafFunction;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.LessOrEqual;
import org.apache.paimon.predicate.LessThan;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/** File and page pruning for range conjunctions on the two axes of a numeric R-tree. */
public final class RTreeNumericPredicate {

    private final List<Predicate> predicates;
    private final List<Bound> bounds;

    private RTreeNumericPredicate(List<Predicate> predicates, List<Bound> bounds) {
        this.predicates = predicates;
        this.bounds = bounds;
    }

    public static boolean supports(DataType type) {
        switch (type.getTypeRoot()) {
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case DECIMAL:
                return true;
            default:
                return false;
        }
    }

    public static double coordinate(Object value) {
        return value instanceof Decimal
                ? ((Decimal) value).toBigDecimal().doubleValue()
                : ((Number) value).doubleValue();
    }

    public static boolean exact(List<DataField> fields) {
        return fields.stream().allMatch(field -> exact(field.type()));
    }

    private static boolean exact(DataType type) {
        switch (type.getTypeRoot()) {
            case BIGINT:
            case DECIMAL:
                return false;
            default:
                return true;
        }
    }

    public static Optional<RTreeNumericPredicate> plan(
            List<DataField> fields, Predicate predicate) {
        if (fields.size() != 2
                || !(predicate instanceof CompoundPredicate)
                || !(((CompoundPredicate) predicate).function() instanceof And)) {
            return Optional.empty();
        }
        List<Predicate> used = new ArrayList<>();
        List<Bound> bounds = new ArrayList<>();
        boolean x = false;
        boolean y = false;
        for (Predicate child : ((CompoundPredicate) predicate).children()) {
            if (!(child instanceof LeafPredicate)) {
                continue;
            }
            LeafPredicate leaf = (LeafPredicate) child;
            if (!leaf.fieldRefOptional().isPresent() || leaf.literals().size() != 1) {
                continue;
            }
            String field = leaf.fieldRefOptional().get().name();
            int axis =
                    fields.get(0).name().equals(field)
                            ? 0
                            : fields.get(1).name().equals(field) ? 1 : -1;
            Object literal = leaf.literals().get(0);
            LeafFunction function = leaf.function();
            if (axis < 0
                    || !(literal instanceof Number || literal instanceof Decimal)
                    || !(function instanceof Equal
                            || function instanceof GreaterThan
                            || function instanceof GreaterOrEqual
                            || function instanceof LessThan
                            || function instanceof LessOrEqual)) {
                continue;
            }
            double value = coordinate(literal);
            if (!Double.isFinite(value)) {
                continue;
            }
            bounds.add(new Bound(axis, function, value, exact(fields.get(axis).type())));
            used.add(leaf);
            x |= axis == 0;
            y |= axis == 1;
        }
        // With a NULL on either axis the row is omitted from the tree. Both axes must
        // participate in the conjunction before their absence can rule out a match.
        return x && y ? Optional.of(new RTreeNumericPredicate(used, bounds)) : Optional.empty();
    }

    public List<Predicate> predicates() {
        return Collections.unmodifiableList(predicates);
    }

    public boolean mayMatch(BoundingBox box) {
        if (box.isEmpty()) {
            return false;
        }
        for (Bound bound : bounds) {
            if (!bound.mayMatch(box)) {
                return false;
            }
        }
        return true;
    }

    private static final class Bound {
        private final int axis;
        private final LeafFunction function;
        private final double value;
        private final boolean exact;

        private Bound(int axis, LeafFunction function, double value, boolean exact) {
            this.axis = axis;
            this.function = function;
            this.value = value;
            this.exact = exact;
        }

        private boolean mayMatch(BoundingBox box) {
            int min = Double.compare(axis == 0 ? box.minX() : box.minY(), value);
            int max = Double.compare(axis == 0 ? box.maxX() : box.maxY(), value);
            if (function instanceof Equal) {
                return min <= 0 && max >= 0;
            }
            if (function instanceof GreaterThan || function instanceof GreaterOrEqual) {
                return max > 0 || (max == 0 && (!exact || function instanceof GreaterOrEqual));
            }
            return min < 0 || (min == 0 && (!exact || function instanceof LessOrEqual));
        }
    }
}
