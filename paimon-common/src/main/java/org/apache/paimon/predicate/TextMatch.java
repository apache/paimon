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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.globalindex.GlobalIndexerFactory;
import org.apache.paimon.globalindex.GlobalIndexerFactoryUtils;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.apache.paimon.shade.guava30.com.google.common.collect.MapMaker;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Term membership with plain query text and the column's analysis options as string literals.
 *
 * <p>Row evaluation requires a full-text provider implementing {@link
 * GlobalIndexerFactory#matchesText}.
 */
public final class TextMatch extends LeafTernaryFunction {

    private static final long serialVersionUID = 1L;

    public static final String INDEX_TYPE = "full-text";
    public static final TextMatch ANY = new TextMatch(false);
    public static final TextMatch ALL = new TextMatch(true);

    // A plugin may only be visible to the job's context loader. Avoid SPI discovery per row
    // without pinning the loader, either directly or through the provider's class.
    private static final ConcurrentMap<ClassLoader, GlobalIndexerFactory> FACTORIES =
            new MapMaker().weakKeys().weakValues().makeMap();

    private final boolean all;

    private TextMatch(boolean all) {
        this.all = all;
    }

    public static boolean isPresentIn(@Nullable Predicate predicate) {
        if (predicate instanceof CompoundPredicate) {
            return ((CompoundPredicate) predicate)
                    .children().stream().anyMatch(TextMatch::isPresentIn);
        }
        return predicate instanceof LeafPredicate
                && ((LeafPredicate) predicate).function() instanceof TextMatch;
    }

    public static String options(CoreOptions options, String column) {
        return JsonSerdeUtil.toFlatJson(
                new TreeMap<>(
                        options.fullTextIndexOptions(column).removePrefix("full-text.").toMap()));
    }

    public static boolean matches(String text, String query, boolean all, String options) {
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        GlobalIndexerFactory factory =
                loader == null
                        ? GlobalIndexerFactoryUtils.load(INDEX_TYPE)
                        : FACTORIES.computeIfAbsent(
                                loader, ignored -> GlobalIndexerFactoryUtils.load(INDEX_TYPE));
        return factory.matchesText(text, query, all, options);
    }

    @Override
    public DataType literalType(DataType fieldType) {
        return DataTypes.STRING();
    }

    @Override
    public boolean test(DataType type, Object field, Object query, Object options) {
        return matches(field.toString(), query.toString(), all, options.toString());
    }

    @Override
    public boolean test(
            DataType type,
            long rowCount,
            Object min,
            Object max,
            Long nullCount,
            Object query,
            Object options) {
        // String bounds cannot exclude a term inside a value.
        return true;
    }

    @Override
    public Optional<LeafFunction> negate() {
        return Optional.empty();
    }

    @Override
    public <T> T visit(FunctionVisitor<T> visitor, FieldRef fieldRef, List<Object> literals) {
        return visitor.visitTextMatch(
                fieldRef, literals.get(0).toString(), all, literals.get(1).toString());
    }

    @Override
    public String toJson() {
        return all ? "MATCH_ALL" : "MATCH_ANY";
    }

    @Override
    public String toString() {
        return toJson();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof TextMatch && ((TextMatch) other).all == all;
    }

    @Override
    public int hashCode() {
        return toJson().hashCode();
    }
}
