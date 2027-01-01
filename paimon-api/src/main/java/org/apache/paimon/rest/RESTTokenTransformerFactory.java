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

package org.apache.paimon.rest;

import org.apache.paimon.annotation.Experimental;
import org.apache.paimon.factories.Factory;
import org.apache.paimon.factories.FactoryException;
import org.apache.paimon.factories.FactoryUtil;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.StringUtils;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.apache.paimon.rest.RESTCatalogOptions.DATA_TOKEN_TRANSFORMER;

/**
 * Factory for creating {@link RESTTokenTransformer} instances discovered via {@link
 * java.util.ServiceLoader} under {@code META-INF/services/org.apache.paimon.factories.Factory}.
 *
 * <p>Factories are looked up with the class loader that loaded Paimon first and then with the job
 * class loader, so a plugin jar shipped only with a job is found while Paimon sits on a shared
 * cluster classpath. {@code RESTTokenFileIO} uses the context class loader of the thread that
 * creates or deserializes it as the job class loader.
 *
 * <p>{@link #create(Options)} may be invoked once per {@code RESTTokenFileIO} instance and again on
 * workers after deserialization if the token must be loaded or refreshed there; implementations
 * that maintain HTTP clients, caches, or background threads should share them rather than
 * allocating unclosed per-instance resources.
 */
@Experimental
public interface RESTTokenTransformerFactory extends Factory {

    RESTTokenTransformer create(Options options);

    /** Creates the configured transformers using the current context class loader. */
    static List<RESTTokenTransformer> createTokenTransformers(Options options) {
        return createTokenTransformers(options, Thread.currentThread().getContextClassLoader());
    }

    /**
     * Creates the transformers configured in {@code data-token.transformer}, in order. Each
     * identifier is resolved with Paimon's class loader first and then with {@code jobClassLoader},
     * which is scanned at most once per call and not cached, so it is not retained after the job
     * ends.
     */
    static List<RESTTokenTransformer> createTokenTransformers(
            Options options, @Nullable ClassLoader jobClassLoader) {
        String configured = options.get(DATA_TOKEN_TRANSFORMER);
        if (StringUtils.isNullOrWhitespaceOnly(configured)) {
            return Collections.emptyList();
        }
        ClassLoader paimonClassLoader = RESTTokenTransformerFactory.class.getClassLoader();
        List<String> paimonIdentifiers =
                FactoryUtil.discoverIdentifiers(
                        paimonClassLoader, RESTTokenTransformerFactory.class);
        List<RESTTokenTransformerFactory> jobFactories = null;
        List<RESTTokenTransformer> transformers = new ArrayList<>();
        for (String part : configured.split(",")) {
            String identifier = part.trim();
            if (identifier.isEmpty()) {
                continue;
            }
            RESTTokenTransformerFactory factory;
            if (paimonIdentifiers.contains(identifier)) {
                factory =
                        FactoryUtil.discoverFactory(
                                paimonClassLoader, RESTTokenTransformerFactory.class, identifier);
            } else {
                if (jobFactories == null) {
                    jobFactories = new ArrayList<>();
                    if (jobClassLoader != null && jobClassLoader != paimonClassLoader) {
                        for (Factory candidate :
                                FactoryUtil.discoverFactories(jobClassLoader, Factory.class)) {
                            if (candidate instanceof RESTTokenTransformerFactory) {
                                jobFactories.add((RESTTokenTransformerFactory) candidate);
                            }
                        }
                    }
                }
                List<RESTTokenTransformerFactory> matches =
                        jobFactories.stream()
                                .filter(f -> identifier.equals(f.identifier()))
                                .collect(Collectors.toList());
                if (matches.size() > 1) {
                    throw new FactoryException(
                            String.format(
                                    "Multiple factories for identifier '%s' that implement '%s' "
                                            + "found in the job class loader.\n\n"
                                            + "Ambiguous factory classes are:\n\n%s",
                                    identifier,
                                    RESTTokenTransformerFactory.class.getName(),
                                    matches.stream()
                                            .map(f -> f.getClass().getName())
                                            .sorted()
                                            .collect(Collectors.joining("\n"))));
                }
                if (matches.isEmpty()) {
                    Set<String> available = new TreeSet<>(paimonIdentifiers);
                    jobFactories.forEach(f -> available.add(f.identifier()));
                    throw new FactoryException(
                            String.format(
                                    "Could not find any factory for identifier '%s' configured "
                                            + "in '%s' that implements '%s' in Paimon's or the "
                                            + "job class loader.\n\n"
                                            + "Available factory identifiers are:\n\n%s",
                                    identifier,
                                    DATA_TOKEN_TRANSFORMER.key(),
                                    RESTTokenTransformerFactory.class.getName(),
                                    available.isEmpty() ? "(none)" : String.join("\n", available)));
                }
                factory = matches.get(0);
            }
            RESTTokenTransformer transformer = factory.create(new Options(options.toMap()));
            if (transformer == null) {
                throw new IllegalStateException(
                        String.format(
                                "RESTTokenTransformerFactory '%s' returned a null transformer.",
                                identifier));
            }
            transformers.add(transformer);
        }
        return Collections.unmodifiableList(transformers);
    }
}
