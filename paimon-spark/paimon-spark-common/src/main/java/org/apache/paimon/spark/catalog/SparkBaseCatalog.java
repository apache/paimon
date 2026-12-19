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

package org.apache.paimon.spark.catalog;

import org.apache.paimon.catalog.CachingCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.hadoop.HadoopFileIO;
import org.apache.paimon.spark.SparkProcedures;
import org.apache.paimon.spark.SparkSource;
import org.apache.paimon.spark.analysis.NoSuchProcedureException;
import org.apache.paimon.spark.procedure.Procedure;
import org.apache.paimon.spark.procedure.ProcedureBuilder;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;

import org.apache.hadoop.fs.FileSystem;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.CatalogManager;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.StagingTableCatalog;
import org.apache.spark.sql.connector.catalog.SupportsNamespaces;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableCatalogCapability;

import javax.annotation.Nullable;

import java.lang.ref.WeakReference;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.WeakHashMap;

import static org.apache.paimon.catalog.Catalog.SYSTEM_DATABASE_NAME;
import static org.apache.spark.sql.connector.catalog.TableCatalogCapability.SUPPORT_COLUMN_DEFAULT_VALUE;

/** Spark base catalog. */
public abstract class SparkBaseCatalog
        implements TableCatalog,
                SupportsNamespaces,
                ProcedureCatalog,
                WithPaimonCatalog,
                StagingTableCatalog {

    private static final Map<CatalogManager, List<WeakReference<SparkBaseCatalog>>>
            INITIALIZED_CATALOGS = new WeakHashMap<>();

    protected String catalogName;

    protected final void registerCatalog(CatalogManager catalogManager) {
        synchronized (INITIALIZED_CATALOGS) {
            List<WeakReference<SparkBaseCatalog>> catalogs =
                    INITIALIZED_CATALOGS.computeIfAbsent(catalogManager, k -> new ArrayList<>());
            Iterator<WeakReference<SparkBaseCatalog>> it = catalogs.iterator();
            while (it.hasNext()) {
                SparkBaseCatalog existing = it.next().get();
                if (existing == null) {
                    it.remove();
                } else if (existing == this) {
                    return;
                }
            }
            catalogs.add(new WeakReference<>(this));
        }
    }

    protected final void replaceCatalog(CatalogManager catalogManager, SparkBaseCatalog replaced) {
        synchronized (INITIALIZED_CATALOGS) {
            List<WeakReference<SparkBaseCatalog>> catalogs =
                    INITIALIZED_CATALOGS.computeIfAbsent(catalogManager, k -> new ArrayList<>());
            Iterator<WeakReference<SparkBaseCatalog>> it = catalogs.iterator();
            boolean present = false;
            while (it.hasNext()) {
                SparkBaseCatalog existing = it.next().get();
                if (existing == null || existing == replaced) {
                    it.remove();
                } else if (existing == this) {
                    present = true;
                }
            }
            if (!present) {
                catalogs.add(new WeakReference<>(this));
            }
        }
    }

    /**
     * Invalidate any cached entries for {@code table} across Paimon catalogs initialized in {@code
     * sparkSession}, without initializing unloaded catalogs or affecting other sessions.
     */
    public static void invalidateCachedTable(
            @Nullable SparkSession sparkSession, FileStoreTable table) {
        invalidateCachedTable(sparkSession, table, null);
    }

    /**
     * Invalidate cached entries for {@code table} whose cached schema id differs from {@code
     * expectedSchemaId}.
     */
    public static void invalidateStaleCachedTable(
            @Nullable SparkSession sparkSession, FileStoreTable table, long expectedSchemaId) {
        invalidateCachedTable(sparkSession, table, expectedSchemaId);
    }

    private static void invalidateCachedTable(
            @Nullable SparkSession sparkSession,
            FileStoreTable table,
            @Nullable Long expectedSchemaId) {
        if (sparkSession == null) {
            return;
        }
        List<SparkBaseCatalog> catalogs = new ArrayList<>();
        CatalogManager catalogManager = sparkSession.sessionState().catalogManager();
        synchronized (INITIALIZED_CATALOGS) {
            List<WeakReference<SparkBaseCatalog>> refs = INITIALIZED_CATALOGS.get(catalogManager);
            if (refs != null) {
                Iterator<WeakReference<SparkBaseCatalog>> it = refs.iterator();
                while (it.hasNext()) {
                    SparkBaseCatalog catalog = it.next().get();
                    if (catalog == null) {
                        it.remove();
                    } else {
                        catalogs.add(catalog);
                    }
                }
            }
        }
        for (SparkBaseCatalog catalog : catalogs) {
            invalidateCachedTableInCatalog(catalog, table, expectedSchemaId);
        }
    }

    private static void invalidateCachedTableInCatalog(
            SparkBaseCatalog catalog, FileStoreTable table, @Nullable Long expectedSchemaId) {
        Catalog paimonCatalog = catalog.paimonCatalog();
        while (paimonCatalog instanceof DelegateCatalog
                && !(paimonCatalog instanceof CachingCatalog)) {
            paimonCatalog = ((DelegateCatalog) paimonCatalog).wrapped();
        }
        if (!(paimonCatalog instanceof CachingCatalog)) {
            return;
        }
        CachingCatalog cachingCatalog = (CachingCatalog) paimonCatalog;
        List<org.apache.paimon.catalog.Identifier> matchedIdentifiers = new ArrayList<>();
        for (Map.Entry<org.apache.paimon.catalog.Identifier, Table> entry :
                cachingCatalog.tableCache().asMap().entrySet()) {
            Table cachedTable = entry.getValue();
            if (cachedTable instanceof FileStoreTable) {
                FileStoreTable cachedFileStoreTable = (FileStoreTable) cachedTable;
                boolean staleCheckPassed =
                        expectedSchemaId == null
                                || cachedFileStoreTable.schema().id() != expectedSchemaId;
                if (staleCheckPassed && sameLocation(cachedFileStoreTable, table)) {
                    matchedIdentifiers.add(entry.getKey());
                }
            }
        }
        for (org.apache.paimon.catalog.Identifier ident : matchedIdentifiers) {
            catalog.invalidateTable(
                    Identifier.of(new String[] {ident.getDatabaseName()}, ident.getObjectName()));
        }
    }

    private static boolean sameLocation(FileStoreTable left, FileStoreTable right) {
        if (left.location().equals(right.location())) {
            return true;
        }
        URI leftUri = left.location().toUri();
        URI rightUri = right.location().toUri();
        String leftScheme = resolveScheme(leftUri, left.fileIO());
        String rightScheme = resolveScheme(rightUri, right.fileIO());
        if (!Objects.equals(leftScheme, rightScheme)) {
            return false;
        }
        String leftAuthority = resolveAuthority(leftUri, left.fileIO());
        String rightAuthority = resolveAuthority(rightUri, right.fileIO());
        return Objects.equals(leftAuthority, rightAuthority)
                && Objects.equals(
                        normalizePath(leftUri.getPath(), leftScheme),
                        normalizePath(rightUri.getPath(), rightScheme));
    }

    private static String resolveScheme(URI uri, FileIO fileIO) {
        if (uri.getScheme() != null) {
            return canonicalScheme(uri.getScheme());
        }
        if (fileIO instanceof HadoopFileIO) {
            URI defaultUri = FileSystem.getDefaultUri(((HadoopFileIO) fileIO).hadoopConf());
            if (defaultUri != null && defaultUri.getScheme() != null) {
                return canonicalScheme(defaultUri.getScheme());
            }
        }
        return "file";
    }

    @Nullable
    private static String resolveAuthority(URI uri, FileIO fileIO) {
        if (uri.getScheme() != null) {
            return normalizeAuthority(uri.getAuthority());
        }
        if (uri.getAuthority() != null && !uri.getAuthority().isEmpty()) {
            return uri.getAuthority().toLowerCase(Locale.ROOT);
        }
        if (fileIO instanceof HadoopFileIO) {
            URI defaultUri = FileSystem.getDefaultUri(((HadoopFileIO) fileIO).hadoopConf());
            if (defaultUri != null) {
                return normalizeAuthority(defaultUri.getAuthority());
            }
        }
        return null;
    }

    private static String canonicalScheme(String scheme) {
        String lower = scheme.toLowerCase(Locale.ROOT);
        if ("s3a".equals(lower) || "s3n".equals(lower)) {
            return "s3";
        }
        return lower;
    }

    @Nullable
    private static String normalizeAuthority(@Nullable String authority) {
        if (authority == null || authority.isEmpty()) {
            return null;
        }
        return authority.toLowerCase(Locale.ROOT);
    }

    @Nullable
    private static String normalizePath(@Nullable String path, String canonicalScheme) {
        if (path == null) {
            return null;
        }
        String normalized = path;
        if (normalized.length() > 1 && normalized.endsWith("/")) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        if ("file".equals(canonicalScheme)
                && normalized.length() >= 3
                && normalized.charAt(0) == '/'
                && Character.isLetter(normalized.charAt(1))
                && normalized.charAt(2) == ':') {
            normalized =
                    "/" + Character.toLowerCase(normalized.charAt(1)) + normalized.substring(2);
        }
        return normalized;
    }

    @Override
    public String name() {
        return catalogName;
    }

    public Set<TableCatalogCapability> capabilities() {
        return Collections.singleton(SUPPORT_COLUMN_DEFAULT_VALUE);
    }

    @Override
    public Procedure loadProcedure(Identifier identifier) throws NoSuchProcedureException {
        if (isSystemNamespace(identifier.namespace())) {
            ProcedureBuilder builder = SparkProcedures.newBuilder(identifier.name());
            if (builder != null) {
                return builder.withTableCatalog(this).build();
            }
        }
        throw new NoSuchProcedureException(identifier);
    }

    public static boolean usePaimon(@Nullable String provider) {
        return provider == null || SparkSource.NAME().equalsIgnoreCase(provider);
    }

    public static boolean isSystemNamespace(String[] namespace) {
        return namespace.length == 1 && namespace[0].equalsIgnoreCase(SYSTEM_DATABASE_NAME);
    }
}
