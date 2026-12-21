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

package org.apache.paimon.view;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;

import org.apache.paimon.shade.guava30.com.google.common.hash.Hashing;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

import static java.nio.charset.StandardCharsets.UTF_8;

/** Options recording how Spark binds the relations of a Paimon view. */
public final class SparkViewOptions {

    public static final String DIALECT = "spark";
    public static final String RESOLVE_IN_VIEW_NAMESPACE = "spark.view.resolve-in-view-namespace";
    public static final String REFERRED_CATALOGS = "spark.view.referred-catalogs";
    public static final String FILE_RELATIONS = "spark.view.file-relations";
    public static final String BINDING_QUERY = "spark.view.binding-query";
    public static final String DEFAULT_REFERRED_CATALOGS = "spark.view.default-referred-catalogs";
    public static final String DEFAULT_FILE_RELATIONS = "spark.view.default-file-relations";

    private static final int MAX_ALTER_ATTEMPTS = 5;

    private SparkViewOptions() {}

    public static String queryFingerprint(String query) {
        return Hashing.sha256().hashString(query, UTF_8).toString();
    }

    /** Uses recorded bindings only for the SQL they describe. */
    public static Map<String, String> effectiveOptions(View view) {
        Map<String, String> options =
                view.options() == null ? Collections.emptyMap() : view.options();
        String bindingQuery = options.get(BINDING_QUERY);
        if (bindingQuery == null) {
            return options;
        }
        String currentQuery = view.query(DIALECT);
        if (currentQuery != null && bindingQuery.equals(queryFingerprint(currentQuery))) {
            return options;
        }

        Map<String, String> effective = new HashMap<>(options);
        effective.remove(REFERRED_CATALOGS);
        effective.remove(FILE_RELATIONS);
        if (currentQuery != null && currentQuery.equals(view.query())) {
            String catalogs = options.get(DEFAULT_REFERRED_CATALOGS);
            String files = options.get(DEFAULT_FILE_RELATIONS);
            if (catalogs != null) {
                effective.put(REFERRED_CATALOGS, catalogs);
            }
            if (files != null) {
                effective.put(FILE_RELATIONS, files);
            }
        }
        return effective;
    }

    /**
     * Alters the Spark dialect and its bindings in one write. A new query replaces the active
     * bindings, preserving the default query's bindings for when it applies again. The supplier is
     * only called for changed SQL that needs new bindings. Engines that cannot analyze Spark SQL
     * supply an empty map, leaving the reader to resolve the new query's relations.
     */
    public static void alterDialect(
            Catalog catalog,
            Identifier identifier,
            ViewChange dialectChange,
            @Nullable String query,
            Supplier<Map<String, String>> newBindings)
            throws Catalog.ViewNotExistException, Catalog.DialectAlreadyExistException,
                    Catalog.DialectNotExistException {
        for (int attempt = 1; ; attempt++) {
            View view = catalog.getView(identifier);
            String dialectQuery = view.dialects().get(DIALECT);
            boolean exists = view.dialects().containsKey(DIALECT);
            boolean adding = dialectChange instanceof ViewChange.AddDialect;
            // Invalid operations can fail at this read, before Spark analyzes a replacement SQL.
            if (adding && exists) {
                throw new Catalog.DialectAlreadyExistException(identifier, DIALECT);
            }
            if (!adding && !exists) {
                throw new Catalog.DialectNotExistException(identifier, DIALECT);
            }
            Map<String, String> options =
                    view.options() == null ? Collections.emptyMap() : view.options();
            Map<String, String> expected = new HashMap<>();
            expected.put(RESOLVE_IN_VIEW_NAMESPACE, options.get(RESOLVE_IN_VIEW_NAMESPACE));
            expected.put(REFERRED_CATALOGS, options.get(REFERRED_CATALOGS));
            expected.put(DEFAULT_REFERRED_CATALOGS, options.get(DEFAULT_REFERRED_CATALOGS));
            expected.put(FILE_RELATIONS, options.get(FILE_RELATIONS));
            expected.put(BINDING_QUERY, options.get(BINDING_QUERY));
            expected.put(DEFAULT_FILE_RELATIONS, options.get(DEFAULT_FILE_RELATIONS));

            List<ViewChange> changes = new ArrayList<>();
            changes.add(ViewChange.assertViewState(DIALECT, view.query(), dialectQuery, expected));
            changes.add(dialectChange);
            if ("true".equalsIgnoreCase(options.get(RESOLVE_IN_VIEW_NAMESPACE))) {
                String defaultQuery = view.query();
                String currentQuery = dialectQuery == null ? defaultQuery : dialectQuery;
                String bindingQuery = options.get(BINDING_QUERY);
                String defaultFingerprint =
                        defaultQuery == null ? null : queryFingerprint(defaultQuery);
                boolean defaultBindingIsActive =
                        defaultQuery != null
                                && (bindingQuery == null
                                        ? defaultQuery.equals(currentQuery)
                                        : bindingQuery.equals(defaultFingerprint));
                boolean useDefault = query == null || query.equals(defaultQuery);
                if (useDefault || !Objects.equals(query, currentQuery)) {
                    Map<String, String> replacement =
                            useDefault ? Collections.emptyMap() : newBindings.get();
                    updateBinding(
                            changes,
                            options,
                            replacement,
                            useDefault,
                            defaultBindingIsActive,
                            REFERRED_CATALOGS,
                            DEFAULT_REFERRED_CATALOGS);
                    updateBinding(
                            changes,
                            options,
                            replacement,
                            useDefault,
                            defaultBindingIsActive,
                            FILE_RELATIONS,
                            DEFAULT_FILE_RELATIONS);
                    String fingerprint = useDefault ? defaultFingerprint : queryFingerprint(query);
                    if (fingerprint != null) {
                        changes.add(ViewChange.setOption(BINDING_QUERY, fingerprint));
                    } else {
                        changes.add(ViewChange.removeOption(BINDING_QUERY));
                    }
                }
            }

            try {
                catalog.alterView(identifier, changes, false);
                return;
            } catch (Catalog.ViewChangedException e) {
                if (attempt == MAX_ALTER_ATTEMPTS) {
                    throw e;
                }
            }
        }
    }

    private static void updateBinding(
            List<ViewChange> changes,
            Map<String, String> options,
            Map<String, String> replacement,
            boolean useDefault,
            boolean defaultBindingIsActive,
            String activeKey,
            String defaultKey) {
        String active = options.get(activeKey);
        String saved = options.get(defaultKey);
        if (useDefault) {
            if (saved != null) {
                changes.add(ViewChange.setOption(activeKey, saved));
                changes.add(ViewChange.removeOption(defaultKey));
            } else if (!defaultBindingIsActive && options.containsKey(activeKey)) {
                changes.add(ViewChange.removeOption(activeKey));
            }
        } else {
            if (defaultBindingIsActive && saved == null && active != null) {
                changes.add(ViewChange.setOption(defaultKey, active));
            }
            String updated = replacement.get(activeKey);
            if (updated != null) {
                changes.add(ViewChange.setOption(activeKey, updated));
            } else if (options.containsKey(activeKey)) {
                changes.add(ViewChange.removeOption(activeKey));
            }
        }
    }
}
