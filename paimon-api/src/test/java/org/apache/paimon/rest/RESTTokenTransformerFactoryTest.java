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

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.factories.FactoryException;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLConnection;
import java.net.URLStreamHandler;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.paimon.rest.RESTCatalogOptions.DATA_TOKEN_TRANSFORMER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link RESTTokenTransformerFactory}. */
class RESTTokenTransformerFactoryTest {

    @Test
    void testUnsetAndBlankOptionReturnsEmpty() {
        assertThat(RESTTokenTransformerFactory.createTokenTransformers(new Options())).isEmpty();

        Options blank = new Options();
        blank.set(DATA_TOKEN_TRANSFORMER, "  ");
        assertThat(RESTTokenTransformerFactory.createTokenTransformers(blank)).isEmpty();

        Options commasOnly = new Options();
        commasOnly.set(DATA_TOKEN_TRANSFORMER, " , , ");
        assertThat(RESTTokenTransformerFactory.createTokenTransformers(commasOnly)).isEmpty();
    }

    @Test
    void testCreatesChainedTransformersInOrderWithDefensiveOptionsCopy() {
        Options options = new Options();
        options.set(DATA_TOKEN_TRANSFORMER, " first-test , , second-test ");
        options.set("custom.prefix", "v1");

        List<RESTTokenTransformer> transformers =
                RESTTokenTransformerFactory.createTokenTransformers(options);
        assertThat(transformers).hasSize(2);
        // Factory mutating its Options copy must not leak into caller's Options.
        assertThat(options.get("mutated.by.factory")).isNull();

        Map<String, String> token = Collections.singletonMap("order", "init");
        Identifier id = Identifier.create("db", "tbl");
        Path path = new Path("oss://bucket/db/tbl");
        for (RESTTokenTransformer transformer : transformers) {
            token = transformer.transform(id, path, token);
        }
        assertThat(token).containsEntry("order", "init->first(v1)->second");
    }

    @Test
    void testUnknownIdentifierAndNullReturnFailFast() {
        Options unknown = new Options();
        unknown.set(DATA_TOKEN_TRANSFORMER, "does-not-exist");
        assertThatThrownBy(() -> RESTTokenTransformerFactory.createTokenTransformers(unknown))
                .isInstanceOf(FactoryException.class)
                .hasMessageContaining("does-not-exist");

        Options nullReturn = new Options();
        nullReturn.set(DATA_TOKEN_TRANSFORMER, "null-test");
        assertThatThrownBy(() -> RESTTokenTransformerFactory.createTokenTransformers(nullReturn))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("null-test");
    }

    @Test
    void testFallsBackToContextClassLoaderForJobScopedFactories() {
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        Identifier id = Identifier.create("db", "tbl");
        Path path = new Path("oss://bucket/db/tbl");
        try {
            // A job-scoped factory only visible to the context class loader, plus a duplicate of a
            // factory that Paimon's own class loader already provides.
            Thread.currentThread()
                    .setContextClassLoader(
                            new ServiceOverrideClassLoader(
                                    original,
                                    TcclOnlyFactory.class.getName(),
                                    DuplicateFirstFactory.class.getName()));
            Options options = new Options();
            options.set(DATA_TOKEN_TRANSFORMER, "tccl-only-test,first-test");
            List<RESTTokenTransformer> transformers =
                    RESTTokenTransformerFactory.createTokenTransformers(options);
            assertThat(transformers).hasSize(2);
            assertThat(transformers.get(0).transform(id, path, Collections.emptyMap()))
                    .containsEntry("source", "tccl");
            // Paimon's own factory wins over the context class loader duplicate.
            assertThat(
                            transformers
                                    .get(1)
                                    .transform(id, path, Collections.singletonMap("order", "init")))
                    .containsEntry("order", "init->first(null)");

            // Ambiguous job-scoped factories are reported instead of picking one.
            Thread.currentThread()
                    .setContextClassLoader(
                            new ServiceOverrideClassLoader(
                                    original,
                                    TcclOnlyFactory.class.getName(),
                                    DuplicateTcclOnlyFactory.class.getName()));
            Options ambiguous = new Options();
            ambiguous.set(DATA_TOKEN_TRANSFORMER, "tccl-only-test");
            assertThatThrownBy(() -> RESTTokenTransformerFactory.createTokenTransformers(ambiguous))
                    .isInstanceOf(FactoryException.class)
                    .hasMessageContaining("Multiple factories")
                    .hasMessageContaining(DuplicateTcclOnlyFactory.class.getName());

            // Still unknown in both class loaders.
            Options unknown = new Options();
            unknown.set(DATA_TOKEN_TRANSFORMER, "does-not-exist");
            assertThatThrownBy(() -> RESTTokenTransformerFactory.createTokenTransformers(unknown))
                    .isInstanceOf(FactoryException.class)
                    .hasMessageContaining("does-not-exist");
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
    }

    @Test
    void testDiscoversAndReportsFactoriesDefinedOnlyByJobClassLoader() {
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        Identifier id = Identifier.create("db", "tbl");
        Path path = new Path("oss://bucket/db/tbl");
        try {
            ClassLoader jobClassLoader = new JobClassLoader(original);
            Thread.currentThread().setContextClassLoader(jobClassLoader);

            Options options = new Options();
            options.set(DATA_TOKEN_TRANSFORMER, "job-only-test");
            List<RESTTokenTransformer> transformers =
                    RESTTokenTransformerFactory.createTokenTransformers(options);
            assertThat(transformers).hasSize(1);
            assertThat(transformers.get(0).transform(id, path, Collections.emptyMap()))
                    .containsEntry("defined-by", JobClassLoader.class.getName());

            // The error names the configured identifier and the identifiers of both loaders.
            Options unknown = new Options();
            unknown.set(DATA_TOKEN_TRANSFORMER, "does-not-exist");
            assertThatThrownBy(() -> RESTTokenTransformerFactory.createTokenTransformers(unknown))
                    .isInstanceOf(FactoryException.class)
                    .hasMessageContaining("'does-not-exist'")
                    .hasMessageContaining(DATA_TOKEN_TRANSFORMER.key())
                    .hasMessageContaining("job-only-test")
                    .hasMessageContaining("first-test");
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
    }

    @Test
    void testUsesGivenJobClassLoaderAndScansItOncePerChain() throws Exception {
        JobClassLoader jobClassLoader =
                new JobClassLoader(Thread.currentThread().getContextClassLoader());
        Options options = new Options();
        options.set(DATA_TOKEN_TRANSFORMER, "job-only-test,first-test,job-only-test");

        // The context class loader is Paimon's own, as on an engine thread that switched it.
        List<RESTTokenTransformer> transformers =
                RESTTokenTransformerFactory.createTokenTransformers(options, jobClassLoader);
        assertThat(transformers).hasSize(3);
        assertThat(
                        transformers
                                .get(0)
                                .transform(
                                        Identifier.create("db", "tbl"),
                                        new Path("oss://bucket/db/tbl"),
                                        Collections.emptyMap()))
                .containsEntry("defined-by", JobClassLoader.class.getName());

        Class<?> jobOnlyClass =
                jobClassLoader.loadClass(JobOnlyRESTTokenTransformerFactory.class.getName());
        assertThat(jobOnlyClass.getClassLoader()).isSameAs(jobClassLoader);
        AtomicInteger instances = (AtomicInteger) jobOnlyClass.getField("INSTANCES").get(null);
        assertThat(instances.get()).isEqualTo(1);
    }

    /** Test factory 1. */
    public static class FirstFactory implements RESTTokenTransformerFactory {
        @Override
        public String identifier() {
            return "first-test";
        }

        @Override
        public RESTTokenTransformer create(Options options) {
            String prefix = options.get("custom.prefix");
            options.set("mutated.by.factory", "yes");
            return (id, path, token) -> {
                Map<String, String> next = new LinkedHashMap<>(token);
                next.put("order", next.get("order") + "->first(" + prefix + ")");
                return next;
            };
        }
    }

    /** Test factory 2. */
    public static class SecondFactory implements RESTTokenTransformerFactory {
        @Override
        public String identifier() {
            return "second-test";
        }

        @Override
        public RESTTokenTransformer create(Options options) {
            return (id, path, token) -> {
                Map<String, String> next = new LinkedHashMap<>(token);
                next.put("order", next.get("order") + "->second");
                return next;
            };
        }
    }

    /** Test factory returning null. */
    public static class NullReturningFactory implements RESTTokenTransformerFactory {
        @Override
        public String identifier() {
            return "null-test";
        }

        @Override
        public RESTTokenTransformer create(Options options) {
            return null;
        }
    }

    /** Test factory only registered in the context class loader. */
    public static class TcclOnlyFactory implements RESTTokenTransformerFactory {
        @Override
        public String identifier() {
            return "tccl-only-test";
        }

        @Override
        public RESTTokenTransformer create(Options options) {
            return (id, path, token) -> Collections.singletonMap("source", "tccl");
        }
    }

    /** Second context class loader factory with the same identifier. */
    public static class DuplicateTcclOnlyFactory implements RESTTokenTransformerFactory {
        @Override
        public String identifier() {
            return "tccl-only-test";
        }

        @Override
        public RESTTokenTransformer create(Options options) {
            return (id, path, token) -> token;
        }
    }

    /** Context class loader factory reusing the identifier of {@link FirstFactory}. */
    public static class DuplicateFirstFactory implements RESTTokenTransformerFactory {
        @Override
        public String identifier() {
            return "first-test";
        }

        @Override
        public RESTTokenTransformer create(Options options) {
            return (id, path, token) -> token;
        }
    }

    /**
     * Job class loader that defines {@link JobOnlyRESTTokenTransformerFactory} itself and registers
     * it, so neither Paimon's class loader nor its service files can see this copy.
     */
    private static class JobClassLoader extends ServiceOverrideClassLoader {

        private static final String JOB_ONLY_CLASS =
                JobOnlyRESTTokenTransformerFactory.class.getName();

        JobClassLoader(ClassLoader parent) {
            super(parent, JOB_ONLY_CLASS);
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!JOB_ONLY_CLASS.equals(name)) {
                return super.loadClass(name, resolve);
            }
            synchronized (getClassLoadingLock(name)) {
                Class<?> loaded = findLoadedClass(name);
                if (loaded == null) {
                    String resource = name.replace('.', '/') + ".class";
                    try (InputStream in = getParent().getResourceAsStream(resource)) {
                        if (in == null) {
                            throw new ClassNotFoundException(name);
                        }
                        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                        byte[] buffer = new byte[4096];
                        int read;
                        while ((read = in.read(buffer)) != -1) {
                            bytes.write(buffer, 0, read);
                        }
                        loaded = defineClass(name, bytes.toByteArray(), 0, bytes.size());
                    } catch (IOException e) {
                        throw new ClassNotFoundException(name, e);
                    }
                }
                if (resolve) {
                    resolveClass(loaded);
                }
                return loaded;
            }
        }
    }

    /** Class loader that exposes only the given factories through the service file. */
    private static class ServiceOverrideClassLoader extends ClassLoader {

        private static final String SERVICE_RESOURCE =
                "META-INF/services/org.apache.paimon.factories.Factory";

        private final byte[] content;

        ServiceOverrideClassLoader(ClassLoader parent, String... factoryClasses) {
            super(parent);
            this.content = String.join("\n", factoryClasses).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public Enumeration<URL> getResources(String name) throws IOException {
            if (!SERVICE_RESOURCE.equals(name)) {
                return super.getResources(name);
            }
            URLStreamHandler handler =
                    new URLStreamHandler() {
                        @Override
                        protected URLConnection openConnection(URL u) {
                            return new URLConnection(u) {
                                @Override
                                public void connect() {}

                                @Override
                                public InputStream getInputStream() {
                                    return new ByteArrayInputStream(content);
                                }
                            };
                        }
                    };
            URL url = new URL("memory", "", -1, "/" + SERVICE_RESOURCE, handler);
            return Collections.enumeration(Collections.singletonList(url));
        }
    }
}
