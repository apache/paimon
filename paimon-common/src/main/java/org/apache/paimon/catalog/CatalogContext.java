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

package org.apache.paimon.catalog;

import org.apache.paimon.annotation.Public;
import org.apache.paimon.fs.FileIOLoader;
import org.apache.paimon.fs.Path;
import org.apache.paimon.hadoop.SerializableConfiguration;
import org.apache.paimon.options.Options;

import org.apache.hadoop.conf.Configuration;

import javax.annotation.Nullable;

import java.io.Serializable;

import static org.apache.paimon.options.CatalogOptions.WAREHOUSE;
import static org.apache.paimon.utils.HadoopUtils.getHadoopConfiguration;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/**
 * Context of catalog.
 *
 * @since 0.4.0
 */
@Public
public class CatalogContext implements Serializable {

    private static final long serialVersionUID = 1L;

    @Nullable private final String name;
    private final Options options;
    @Nullable private final SerializableConfiguration hadoopConf;
    @Nullable private final FileIOLoader preferIOLoader;
    @Nullable private final FileIOLoader fallbackIOLoader;

    private CatalogContext(
            @Nullable String name,
            Options options,
            @Nullable SerializableConfiguration hadoopConf,
            @Nullable FileIOLoader preferIOLoader,
            @Nullable FileIOLoader fallbackIOLoader) {
        this.name = name;
        this.options = checkNotNull(options);
        this.hadoopConf = hadoopConf;
        this.preferIOLoader = preferIOLoader;
        this.fallbackIOLoader = fallbackIOLoader;
    }

    public static CatalogContext create(Path warehouse) {
        Options options = new Options();
        options.set(WAREHOUSE, warehouse.toString());
        return create(options);
    }

    public static CatalogContext create(Options options) {
        return create(options, null, null, null);
    }

    public static CatalogContext create(Options options, Configuration hadoopConf) {
        return create(options, hadoopConf, null, null);
    }

    public static CatalogContext create(Options options, FileIOLoader fallbackIOLoader) {
        return create(options, null, null, fallbackIOLoader);
    }

    public static CatalogContext create(
            Options options, FileIOLoader preferIOLoader, FileIOLoader fallbackIOLoader) {
        return create(options, null, preferIOLoader, fallbackIOLoader);
    }

    public static CatalogContext create(
            Options options,
            @Nullable Configuration hadoopConf,
            @Nullable FileIOLoader preferIOLoader,
            @Nullable FileIOLoader fallbackIOLoader) {
        return new CatalogContext(
                null,
                options,
                loadHadoopConfiguration(options, hadoopConf),
                preferIOLoader,
                fallbackIOLoader);
    }

    /**
     * Returns the optional logical name assigned by the caller. Different registrations of the same
     * catalog may have different names.
     *
     * @since 2.2
     */
    @Nullable
    public String name() {
        return name;
    }

    /**
     * Returns a copy with the given logical catalog name.
     *
     * @since 2.2
     */
    public CatalogContext withName(@Nullable String name) {
        return new CatalogContext(name, options, hadoopConf, preferIOLoader, fallbackIOLoader);
    }

    /**
     * Returns a copy with new options, retaining the name, Hadoop configuration and IO loaders.
     *
     * @since 2.2
     */
    public CatalogContext copyWithOptions(Options options) {
        return new CatalogContext(name, options, hadoopConf, preferIOLoader, fallbackIOLoader);
    }

    public Options options() {
        return options;
    }

    /** Return hadoop {@link Configuration}. */
    public Configuration hadoopConf() {
        if (hadoopConf == null) {
            throw new IllegalStateException(
                    "Hadoop configuration is not available for this CatalogContext.");
        }
        return hadoopConf.get();
    }

    @Nullable
    private static SerializableConfiguration loadHadoopConfiguration(
            Options options, @Nullable Configuration hadoopConf) {
        try {
            return new SerializableConfiguration(
                    hadoopConf == null ? getHadoopConfiguration(options) : hadoopConf);
        } catch (NoClassDefFoundError e) {
            if (isHadoopClassNotFound(e)) {
                return null;
            }
            throw e;
        }
    }

    private static boolean isHadoopClassNotFound(NoClassDefFoundError e) {
        String message = e.getMessage();
        return message != null && message.startsWith("org/apache/hadoop/");
    }

    @Nullable
    public FileIOLoader preferIO() {
        return preferIOLoader;
    }

    @Nullable
    public FileIOLoader fallbackIO() {
        return fallbackIOLoader;
    }
}
