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

package org.apache.paimon.spark;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.ExpireExecutionMode;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.RenamingSnapshotCommit;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.RemoteIterator;
import org.apache.paimon.fs.TemplateEntropyInjectExternalPathProvider;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.DelegatedFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PartitionMarkDone;
import org.apache.paimon.table.PartitionModification;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.SchemaModification;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ChangelogManager;
import org.apache.paimon.utils.SnapshotLoader;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TagManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Isolated {@link FileStoreTable} view used during staged {@code REPLACE TABLE AS SELECT} writes
 * before catalog metadata or live snapshots are mutated.
 */
public final class StagedReplaceFileStoreTable extends DelegatedFileStoreTable {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(StagedReplaceFileStoreTable.class);
    private static final String STAGING_BRANCH_PREFIX = "__paimon_rtas_stage_";

    private final String stageId;
    private final TableSchema userCandidateSchema;
    private transient volatile CoreOptions lazyUserCoreOptions;

    private StagedReplaceFileStoreTable(
            String stageId, TableSchema userCandidateSchema, FileStoreTable wrapped) {
        super(wrapped);
        this.stageId = stageId;
        this.userCandidateSchema = userCandidateSchema;
    }

    public static StagedReplaceFileStoreTable create(
            String stageId, FileStoreTable existingTable, TableSchema candidateTableSchema) {
        CatalogEnvironment stagedEnv =
                new StagedCatalogEnvironment(existingTable.catalogEnvironment());
        FileStoreTable wrapped =
                createWrappedTable(
                        stageId,
                        existingTable.fileIO(),
                        existingTable.location(),
                        stagedEnv,
                        candidateTableSchema);
        return new StagedReplaceFileStoreTable(stageId, candidateTableSchema, wrapped);
    }

    static TableSchema withSchemaId(TableSchema schema, long targetSchemaId) {
        if (schema.id() == targetSchemaId) {
            return schema;
        }
        return new TableSchema(
                schema.version(),
                targetSchemaId,
                schema.fields(),
                schema.highestFieldId(),
                schema.partitionKeys(),
                schema.primaryKeys(),
                schema.options(),
                schema.comment(),
                schema.timeMillis());
    }

    private static Map<String, String> buildWrappedOptions(
            String stageId, Map<String, String> userOptions) {
        CoreOptions baseOptions = new CoreOptions(userOptions);
        Map<String, String> stagingOptions = new HashMap<>(userOptions);
        stagingOptions.put(CoreOptions.BRANCH.key(), STAGING_BRANCH_PREFIX + stageId);
        stagingOptions.put(
                CoreOptions.DATA_FILE_PREFIX.key(),
                baseOptions.dataFilePrefix() + "rtas-" + stageId + "-");
        stagingOptions.put(
                CoreOptions.CHANGELOG_FILE_PREFIX.key(),
                baseOptions.changelogFilePrefix() + "rtas-" + stageId + "-");
        stagingOptions.put(CoreOptions.PATH_FACTORY_UUID_PREFIX.key(), "rtas-" + stageId + "-");
        return stagingOptions;
    }

    private static FileStoreTable createWrappedTable(
            String stageId,
            FileIO fileIO,
            Path location,
            CatalogEnvironment stagedEnv,
            TableSchema userCandidateSchema) {
        TableSchema wrappedSchema =
                userCandidateSchema.copy(
                        buildWrappedOptions(stageId, userCandidateSchema.options()));
        return wrappedSchema.primaryKeys().isEmpty()
                ? new StagedAppendOnlyFileStoreTable(
                        fileIO, location, wrappedSchema, stagedEnv, userCandidateSchema)
                : new StagedPrimaryKeyFileStoreTable(
                        fileIO, location, wrappedSchema, stagedEnv, userCandidateSchema);
    }

    public String stageId() {
        return stageId;
    }

    StagedReplaceFileStoreTable withCandidateSchema(TableSchema updatedCandidateSchema) {
        TableSchema normalized = withSchemaId(updatedCandidateSchema, userCandidateSchema.id());
        FileStoreTable updatedWrapped =
                createWrappedTable(
                        stageId,
                        wrapped.fileIO(),
                        wrapped.location(),
                        wrapped.catalogEnvironment(),
                        normalized);
        return new StagedReplaceFileStoreTable(stageId, normalized, updatedWrapped);
    }

    public boolean mergeStagedSchema(
            RowType dataRowType,
            boolean typeWidening,
            boolean allowExplicitCast,
            boolean caseSensitive) {
        StagedReplaceContext context = StagedReplaceContext.get(stageId);
        if (context == null) {
            throw new IllegalStateException(
                    "No active StagedReplaceContext found for stageId " + stageId);
        }
        return context.mergeSchema(dataRowType, typeWidening, allowExplicitCast, caseSensitive);
    }

    void abortBufferedMessagesQuietly(String commitUser, List<CommitMessage> messages) {
        if (messages.isEmpty()) {
            return;
        }
        try {
            TableCommitImpl abortCommit = newAbortOnlyCommit(commitUser);
            try {
                abortCommit.abort(messages);
            } finally {
                abortCommit.close();
            }
        } catch (Exception e) {
            LOG.warn("Failed to abort staged commit messages for stageId {}.", stageId, e);
        }
    }

    void sweepStagedFilesQuietly() {
        String marker = "rtas-" + stageId + "-";
        List<Path> roots = new ArrayList<>();
        roots.add(wrapped.location());
        List<Path> externalPaths = wrapped.store().pathFactory().getExternalPaths();
        if (externalPaths != null) {
            roots.addAll(externalPaths);
        }
        List<Path> globalIndexExternalPaths =
                wrapped.store().pathFactory().getGlobalIndexExternalPaths();
        if (globalIndexExternalPaths != null) {
            roots.addAll(globalIndexExternalPaths);
        }
        FileIO io = wrapped.fileIO();
        for (Path root : roots) {
            if (root.toString()
                    .contains(TemplateEntropyInjectExternalPathProvider.HASH_PLACEHOLDER)) {
                sweepTemplateEntropyRootQuietly(io, root, marker);
            } else {
                sweepDirectoryQuietly(io, root, marker);
            }
        }
    }

    private void sweepTemplateEntropyRootQuietly(FileIO io, Path templateRoot, String marker) {
        try {
            URI uri = templateRoot.toUri();
            String uriPath = uri.getPath();
            String placeholder = TemplateEntropyInjectExternalPathProvider.HASH_PLACEHOLDER;
            if (uriPath == null || !uriPath.contains(placeholder)) {
                sweepDirectoryQuietly(io, templateRoot, marker);
                return;
            }
            int placeholderIdx = uriPath.indexOf(placeholder);
            int prevSlash = uriPath.lastIndexOf('/', placeholderIdx);
            String parentUriPath = prevSlash <= 0 ? "/" : uriPath.substring(0, prevSlash);
            if (parentUriPath.length() == 3
                    && parentUriPath.charAt(0) == '/'
                    && parentUriPath.charAt(2) == ':') {
                parentUriPath = parentUriPath + "/";
            }
            String segPrefix =
                    prevSlash < 0
                            ? uriPath.substring(0, placeholderIdx)
                            : uriPath.substring(prevSlash + 1, placeholderIdx);
            String tailUriTemplate = uriPath.substring(placeholderIdx + placeholder.length());
            Path prefixRoot = new Path(uri.getScheme(), uri.getAuthority(), parentUriPath);
            if (!io.exists(prefixRoot)) {
                return;
            }
            sweepExpandedEntropyHashDirs(
                    io,
                    prefixRoot,
                    0,
                    segPrefix,
                    tailUriTemplate,
                    templateRoot.toString(),
                    new String[3],
                    marker);
        } catch (Exception e) {
            LOG.warn(
                    "Failed to sweep template-entropy staged files under {} for stageId {}.",
                    templateRoot,
                    stageId,
                    e);
        }
    }

    private void sweepExpandedEntropyHashDirs(
            FileIO io,
            Path currentDir,
            int depth,
            String segPrefix,
            String tailUriTemplate,
            String fullTemplateStr,
            String[] matchedLevels,
            String marker)
            throws IOException {
        // EntropyInjectExternalPathProvider#computeHash always produces 4 binary hash directory
        // levels (4 + 4 + 4 + 8 binary digits).
        FileStatus[] statuses = io.listStatus(currentDir);
        if (statuses == null) {
            return;
        }
        String placeholder = TemplateEntropyInjectExternalPathProvider.HASH_PLACEHOLDER;
        for (FileStatus status : statuses) {
            if (!status.isDir()) {
                continue;
            }
            String dirName = status.getPath().getName();
            if (depth == 0) {
                if (dirName.length() == segPrefix.length() + 4 && dirName.startsWith(segPrefix)) {
                    String h0 = dirName.substring(segPrefix.length());
                    if (isBinaryHashDirName(h0)) {
                        matchedLevels[0] = h0;
                        sweepExpandedEntropyHashDirs(
                                io,
                                status.getPath(),
                                1,
                                segPrefix,
                                tailUriTemplate,
                                fullTemplateStr,
                                matchedLevels,
                                marker);
                    }
                }
            } else if (depth < 3) {
                if (dirName.length() == 4 && isBinaryHashDirName(dirName)) {
                    matchedLevels[depth] = dirName;
                    sweepExpandedEntropyHashDirs(
                            io,
                            status.getPath(),
                            depth + 1,
                            segPrefix,
                            tailUriTemplate,
                            fullTemplateStr,
                            matchedLevels,
                            marker);
                }
            } else if (dirName.length() >= 8) {
                String h3 = dirName.substring(0, 8);
                if (isBinaryHashDirName(h3)) {
                    String matchedHash =
                            matchedLevels[0]
                                    + "/"
                                    + matchedLevels[1]
                                    + "/"
                                    + matchedLevels[2]
                                    + "/"
                                    + h3;
                    String expandedTail = tailUriTemplate.replace(placeholder, matchedHash);
                    int nextSlash = expandedTail.indexOf('/');
                    String expectedSegSuffix =
                            nextSlash < 0 ? expandedTail : expandedTail.substring(0, nextSlash);
                    if (dirName.equals(h3 + expectedSegSuffix)) {
                        Path expandedRoot =
                                new Path(fullTemplateStr.replace(placeholder, matchedHash));
                        sweepDirectoryQuietly(io, expandedRoot, marker);
                    }
                }
            }
        }
    }

    private static boolean isBinaryHashDirName(String name) {
        if (name.isEmpty()) {
            return false;
        }
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (c != '0' && c != '1') {
                return false;
            }
        }
        return true;
    }

    private void sweepDirectoryQuietly(FileIO io, Path root, String marker) {
        try {
            if (!io.exists(root)) {
                return;
            }
            RemoteIterator<FileStatus> iter = io.listFilesIterative(root, true);
            try {
                while (iter.hasNext()) {
                    FileStatus status = iter.next();
                    Path candidate = status.getPath();
                    if (candidate.getName().contains(marker)) {
                        io.deleteQuietly(candidate);
                    }
                }
            } finally {
                if (iter instanceof Closeable) {
                    ((Closeable) iter).close();
                }
            }
        } catch (Exception e) {
            LOG.warn(
                    "Failed to sweep uncommitted staged files under {} for stageId {}.",
                    root,
                    stageId,
                    e);
        }
    }

    private TableCommitImpl newAbortOnlyCommit(String commitUser) {
        CoreOptions options = wrapped.coreOptions();
        return new TableCommitImpl(
                wrapped.store().newCommit(commitUser, wrapped),
                null,
                null,
                null,
                null,
                wrapped.consumerManager(),
                ExpireExecutionMode.SYNC,
                wrapped.identifier(),
                options.forceCreatingSnapshot(),
                options.fileOperationThreadNum());
    }

    @Override
    public TableSchema schema() {
        return userCandidateSchema;
    }

    @Override
    public Map<String, String> options() {
        return userCandidateSchema.options();
    }

    @Override
    public CoreOptions coreOptions() {
        CoreOptions options = lazyUserCoreOptions;
        if (options == null) {
            synchronized (this) {
                options = lazyUserCoreOptions;
                if (options == null) {
                    options = new CoreOptions(userCandidateSchema.options());
                    lazyUserCoreOptions = options;
                }
            }
        }
        return options;
    }

    @Override
    public SchemaManager schemaManager() {
        return wrapped.schemaManager();
    }

    @Override
    public TableCommitImpl newCommit(String commitUser) {
        CoreOptions options = wrapped.coreOptions();
        return new StagedTableCommitImpl(
                stageId,
                commitUser,
                wrapped.store().newCommit(commitUser, wrapped),
                wrapped.consumerManager(),
                wrapped.identifier(),
                options.forceCreatingSnapshot(),
                options.fileOperationThreadNum());
    }

    @Override
    public FileStoreTable copy(Map<String, String> dynamicOptions) {
        if (dynamicOptions == null || dynamicOptions.isEmpty()) {
            return this;
        }
        Map<String, String> mergedUserOptions = new HashMap<>(userCandidateSchema.options());
        mergedUserOptions.putAll(dynamicOptions);
        TableSchema updatedUserSchema = userCandidateSchema.copy(mergedUserOptions);

        Map<String, String> wrappedOverrides = new HashMap<>(dynamicOptions);
        Map<String, String> stagedOpts = buildWrappedOptions(stageId, mergedUserOptions);
        wrappedOverrides.put(CoreOptions.BRANCH.key(), stagedOpts.get(CoreOptions.BRANCH.key()));
        wrappedOverrides.put(
                CoreOptions.DATA_FILE_PREFIX.key(),
                stagedOpts.get(CoreOptions.DATA_FILE_PREFIX.key()));
        wrappedOverrides.put(
                CoreOptions.CHANGELOG_FILE_PREFIX.key(),
                stagedOpts.get(CoreOptions.CHANGELOG_FILE_PREFIX.key()));
        wrappedOverrides.put(
                CoreOptions.PATH_FACTORY_UUID_PREFIX.key(),
                stagedOpts.get(CoreOptions.PATH_FACTORY_UUID_PREFIX.key()));

        FileStoreTable copiedWrapped = wrapped.copy(wrappedOverrides);
        copiedWrapped = attachUserSchemaIfNeeded(copiedWrapped, updatedUserSchema);
        return new StagedReplaceFileStoreTable(stageId, updatedUserSchema, copiedWrapped);
    }

    @Override
    public FileStoreTable copyWithoutTimeTravel(Map<String, String> dynamicOptions) {
        if (dynamicOptions == null || dynamicOptions.isEmpty()) {
            return this;
        }
        Map<String, String> mergedUserOptions = new HashMap<>(userCandidateSchema.options());
        mergedUserOptions.putAll(dynamicOptions);
        TableSchema updatedUserSchema = userCandidateSchema.copy(mergedUserOptions);

        Map<String, String> wrappedOverrides = new HashMap<>(dynamicOptions);
        Map<String, String> stagedOpts = buildWrappedOptions(stageId, mergedUserOptions);
        wrappedOverrides.put(CoreOptions.BRANCH.key(), stagedOpts.get(CoreOptions.BRANCH.key()));
        wrappedOverrides.put(
                CoreOptions.DATA_FILE_PREFIX.key(),
                stagedOpts.get(CoreOptions.DATA_FILE_PREFIX.key()));
        wrappedOverrides.put(
                CoreOptions.CHANGELOG_FILE_PREFIX.key(),
                stagedOpts.get(CoreOptions.CHANGELOG_FILE_PREFIX.key()));
        wrappedOverrides.put(
                CoreOptions.PATH_FACTORY_UUID_PREFIX.key(),
                stagedOpts.get(CoreOptions.PATH_FACTORY_UUID_PREFIX.key()));

        FileStoreTable copiedWrapped = wrapped.copyWithoutTimeTravel(wrappedOverrides);
        copiedWrapped = attachUserSchemaIfNeeded(copiedWrapped, updatedUserSchema);
        return new StagedReplaceFileStoreTable(stageId, updatedUserSchema, copiedWrapped);
    }

    @Override
    public FileStoreTable switchToBranch(String branchName) {
        throw new UnsupportedOperationException("Cannot switch branch on staged replace table.");
    }

    @Override
    public FileStoreTable copyWithoutQueryAuth() {
        return copy(new Options().set(CoreOptions.QUERY_AUTH_ENABLED, false).toMap());
    }

    @Override
    public FileStoreTable copy(TableSchema newTableSchema) {
        TableSchema normalizedUserSchema = withSchemaId(newTableSchema, userCandidateSchema.id());
        FileStoreTable copiedWrapped =
                createWrappedTable(
                        stageId,
                        wrapped.fileIO(),
                        wrapped.location(),
                        wrapped.catalogEnvironment(),
                        normalizedUserSchema);
        return new StagedReplaceFileStoreTable(stageId, normalizedUserSchema, copiedWrapped);
    }

    @Override
    public FileStoreTable copyWithLatestSchema() {
        StagedReplaceContext context = StagedReplaceContext.get(stageId);
        if (context == null) {
            return this;
        }
        TableSchema latestCandidate = context.currentCandidateSchema();
        Map<String, String> mergedOptions = new HashMap<>(latestCandidate.options());
        mergedOptions.putAll(userCandidateSchema.options());
        return copy(latestCandidate.copy(mergedOptions));
    }

    private static FileStoreTable attachUserSchemaIfNeeded(
            FileStoreTable copiedWrapped, TableSchema updatedUserSchema) {
        if (copiedWrapped instanceof StagedAppendOnlyFileStoreTable) {
            return ((StagedAppendOnlyFileStoreTable) copiedWrapped)
                    .withUserCandidateSchema(updatedUserSchema);
        }
        if (copiedWrapped instanceof StagedPrimaryKeyFileStoreTable) {
            return ((StagedPrimaryKeyFileStoreTable) copiedWrapped)
                    .withUserCandidateSchema(updatedUserSchema);
        }
        return copiedWrapped;
    }

    private static final class StagedCatalogEnvironment extends CatalogEnvironment {

        private static final long serialVersionUID = 1L;

        private StagedCatalogEnvironment(CatalogEnvironment base) {
            super(
                    base.identifier(),
                    base.uuid(),
                    base.catalogLoader(),
                    null,
                    null,
                    base.catalogContext(),
                    false,
                    false);
        }

        @Override
        public SnapshotCommit snapshotCommit(
                SnapshotManager snapshotManager, CoreOptions options, @Nullable String commitUser) {
            return new RenamingSnapshotCommit(snapshotManager, Lock.empty());
        }

        @Nullable
        @Override
        public PartitionModification partitionModification() {
            return null;
        }

        @Nullable
        @Override
        public PartitionMarkDone partitionMarkDone() {
            return null;
        }

        @Nullable
        @Override
        public SchemaModification schemaModification() {
            return null;
        }

        @Nullable
        @Override
        public SnapshotLoader snapshotLoader() {
            return null;
        }
    }

    private static final class StagedAppendOnlyFileStoreTable extends AppendOnlyFileStoreTable {

        private static final long serialVersionUID = 1L;

        private final TableSchema stagedUserSchema;

        private StagedAppendOnlyFileStoreTable(
                FileIO fileIO,
                Path path,
                TableSchema wrappedSchema,
                CatalogEnvironment catalogEnvironment,
                TableSchema stagedUserSchema) {
            super(fileIO, path, wrappedSchema, catalogEnvironment);
            this.stagedUserSchema = stagedUserSchema;
        }

        @Override
        public SchemaManager schemaManager() {
            return new StagedSchemaManager(fileIO(), location(), stagedUserSchema);
        }

        @Override
        public FileStoreTable copy(TableSchema newTableSchema) {
            FileStoreTable baseCopy = super.copy(newTableSchema);
            if (baseCopy instanceof AppendOnlyFileStoreTable) {
                return new StagedAppendOnlyFileStoreTable(
                        fileIO(),
                        location(),
                        newTableSchema,
                        catalogEnvironment(),
                        stagedUserSchema);
            }
            return baseCopy;
        }

        private StagedAppendOnlyFileStoreTable withUserCandidateSchema(TableSchema updatedUser) {
            return new StagedAppendOnlyFileStoreTable(
                    fileIO(), location(), schema(), catalogEnvironment(), updatedUser);
        }
    }

    private static final class StagedPrimaryKeyFileStoreTable extends PrimaryKeyFileStoreTable {

        private static final long serialVersionUID = 1L;

        private final TableSchema stagedUserSchema;

        private StagedPrimaryKeyFileStoreTable(
                FileIO fileIO,
                Path path,
                TableSchema wrappedSchema,
                CatalogEnvironment catalogEnvironment,
                TableSchema stagedUserSchema) {
            super(fileIO, path, wrappedSchema, catalogEnvironment);
            this.stagedUserSchema = stagedUserSchema;
        }

        @Override
        public SchemaManager schemaManager() {
            return new StagedSchemaManager(fileIO(), location(), stagedUserSchema);
        }

        @Override
        public FileStoreTable copy(TableSchema newTableSchema) {
            FileStoreTable baseCopy = super.copy(newTableSchema);
            if (baseCopy instanceof PrimaryKeyFileStoreTable) {
                return new StagedPrimaryKeyFileStoreTable(
                        fileIO(),
                        location(),
                        newTableSchema,
                        catalogEnvironment(),
                        stagedUserSchema);
            }
            return baseCopy;
        }

        private StagedPrimaryKeyFileStoreTable withUserCandidateSchema(TableSchema updatedUser) {
            return new StagedPrimaryKeyFileStoreTable(
                    fileIO(), location(), schema(), catalogEnvironment(), updatedUser);
        }
    }

    private static final class StagedSchemaManager implements SchemaManager {

        private static final long serialVersionUID = 1L;

        private final FileSystemSchemaManager delegate;
        private final TableSchema candidateSchema;

        private StagedSchemaManager(FileIO fileIO, Path tableRoot, TableSchema candidateSchema) {
            this.delegate = new FileSystemSchemaManager(fileIO, tableRoot);
            this.candidateSchema = candidateSchema;
        }

        @Override
        public SchemaManager copyWithBranch(String branchName) {
            return this;
        }

        @Override
        public Optional<TableSchema> latest() {
            return Optional.of(candidateSchema);
        }

        @Override
        public TableSchema latestOrThrow(String message) {
            return candidateSchema;
        }

        @Override
        public long earliestCreationTime() {
            return candidateSchema.timeMillis();
        }

        @Override
        public List<TableSchema> listAll() {
            List<TableSchema> schemas =
                    delegate.listAll().stream()
                            .filter(s -> s.id() != candidateSchema.id())
                            .collect(Collectors.toList());
            schemas.add(candidateSchema);
            return schemas;
        }

        @Override
        public List<Long> listAllIds() {
            List<Long> ids =
                    delegate.listAllIds().stream()
                            .filter(id -> id != candidateSchema.id())
                            .collect(Collectors.toList());
            ids.add(candidateSchema.id());
            return ids;
        }

        @Override
        public TableSchema createTable(Schema schema) {
            throw new UnsupportedOperationException(
                    "Cannot create schema directly on StagedSchemaManager.");
        }

        @Override
        public TableSchema createTable(Schema schema, boolean externalTable) {
            throw new UnsupportedOperationException(
                    "Cannot create schema directly on StagedSchemaManager.");
        }

        @Override
        public TableSchema commitChanges(SchemaChange... changes) {
            throw new UnsupportedOperationException(
                    "Cannot commit schema changes directly on StagedSchemaManager.");
        }

        @Override
        public TableSchema commitChanges(List<SchemaChange> changes) {
            throw new UnsupportedOperationException(
                    "Cannot commit schema changes directly on StagedSchemaManager.");
        }

        @Override
        public boolean mergeSchema(
                RowType rowType,
                boolean typeWidening,
                boolean allowExplicitCast,
                boolean caseSensitive,
                @Nullable SchemaModification schemaModification) {
            throw new UnsupportedOperationException(
                    "Direct mergeSchema is not supported on StagedSchemaManager; use mergeStagedSchema.");
        }

        @Override
        public boolean commit(TableSchema newSchema) {
            throw new UnsupportedOperationException(
                    "Cannot commit schema directly on StagedSchemaManager.");
        }

        @Override
        public void validateSchema(TableSchema newSchema) {
            delegate.validateSchema(newSchema);
        }

        @Override
        public TableSchema schema(long id) {
            if (id == candidateSchema.id()) {
                return candidateSchema;
            }
            return delegate.schema(id);
        }

        @Override
        public TableSchema tryGetSchema(long id) throws FileNotFoundException {
            if (id == candidateSchema.id()) {
                return candidateSchema;
            }
            return delegate.tryGetSchema(id);
        }

        @Override
        public boolean schemaExists(long id) {
            return id == candidateSchema.id() || delegate.schemaExists(id);
        }

        @Override
        public Path schemaDirectory() {
            return delegate.schemaDirectory();
        }

        @Override
        public Path toSchemaPath(long schemaId) {
            return delegate.toSchemaPath(schemaId);
        }

        @Override
        public List<Path> schemaPaths(Predicate<Long> predicate) throws IOException {
            return delegate.schemaPaths(predicate);
        }

        @Override
        public void deleteSchema(long schemaId) {
            throw new UnsupportedOperationException("Cannot delete schema on StagedSchemaManager.");
        }

        @Override
        public void rollbackTo(
                long targetSchemaId,
                SnapshotManager snapshotManager,
                TagManager tagManager,
                ChangelogManager changelogManager) {
            throw new UnsupportedOperationException(
                    "Cannot rollback schema on StagedSchemaManager.");
        }
    }

    private static final class StagedTableCommitImpl extends TableCommitImpl {

        private final String stageId;
        private final String commitUser;
        @Nullable private Snapshot.Operation capturedOperation;
        private boolean stagedBatchCommitted;

        private StagedTableCommitImpl(
                String stageId,
                String commitUser,
                org.apache.paimon.operation.FileStoreCommit fileStoreCommit,
                org.apache.paimon.consumer.ConsumerManager consumerManager,
                org.apache.paimon.catalog.Identifier tableIdentifier,
                boolean forceCreatingSnapshot,
                int threadNum) {
            super(
                    fileStoreCommit,
                    null,
                    null,
                    null,
                    null,
                    consumerManager,
                    ExpireExecutionMode.SYNC,
                    tableIdentifier,
                    forceCreatingSnapshot,
                    threadNum);
            this.stageId = stageId;
            this.commitUser = commitUser;
        }

        @Override
        public TableCommitImpl withOperation(Snapshot.Operation operation) {
            this.capturedOperation = operation;
            super.withOperation(operation);
            return this;
        }

        @Override
        public TableCommitImpl withOverwrite(@Nullable Map<String, String> spec) {
            if (spec != null && !spec.isEmpty()) {
                throw new UnsupportedOperationException(
                        "Partial partition overwrite is not supported on StagedTableCommitImpl.");
            }
            return this;
        }

        @Override
        public TableCommitImpl withOverwriteStaticPartitions(List<BinaryRow> overwritePartitions) {
            if (overwritePartitions != null && !overwritePartitions.isEmpty()) {
                throw new UnsupportedOperationException(
                        "Static partition overwrite is not supported on StagedTableCommitImpl.");
            }
            return this;
        }

        @Override
        public void commit(List<CommitMessage> commitMessages) {
            if (stagedBatchCommitted) {
                throw new IllegalStateException(
                        "BatchTableCommit only support one-time committing.");
            }
            stagedBatchCommitted = true;
            commit(BatchWriteBuilder.COMMIT_IDENTIFIER, commitMessages);
        }

        @Override
        public void commit(long identifier, List<CommitMessage> commitMessages) {
            bufferMessages(commitMessages);
        }

        @Override
        public void commit(ManifestCommittable committable) {
            bufferMessages(committable.fileCommittables());
        }

        @Override
        public void commitMultiple(
                List<ManifestCommittable> committables, boolean checkAppendFiles) {
            List<CommitMessage> all = new ArrayList<>();
            for (ManifestCommittable committable : committables) {
                all.addAll(committable.fileCommittables());
            }
            bufferMessages(all);
        }

        private void bufferMessages(List<CommitMessage> commitMessages) {
            StagedReplaceContext context = StagedReplaceContext.get(stageId);
            if (context == null) {
                throw new IllegalStateException(
                        "No active StagedReplaceContext found for stageId " + stageId);
            }
            context.recordBufferedCommit(commitUser, commitMessages, capturedOperation);
        }
    }
}
