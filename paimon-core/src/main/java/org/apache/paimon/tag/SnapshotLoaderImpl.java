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

package org.apache.paimon.tag;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogLoader;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.table.Instant;
import org.apache.paimon.table.TableSnapshot;
import org.apache.paimon.utils.SnapshotLoader;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Optional;

/** Implementation of {@link SnapshotLoader}. */
public class SnapshotLoaderImpl implements SnapshotLoader {

    private static final long serialVersionUID = 5515546220307160245L;

    private final CatalogLoader catalogLoader;
    private final Identifier identifier;
    @Nullable private final String uuid;

    public SnapshotLoaderImpl(
            CatalogLoader catalogLoader, Identifier identifier, @Nullable String uuid) {
        this.catalogLoader = catalogLoader;
        this.identifier = identifier;
        this.uuid = uuid;
    }

    @Override
    public Optional<Snapshot> load() throws IOException {
        try (Catalog catalog = catalogLoader.load()) {
            return catalog.loadSnapshot(identifier).map(TableSnapshot::snapshot);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public Optional<Snapshot> load(long snapshotId) throws IOException {
        try (Catalog catalog = catalogLoader.load()) {
            return catalog.loadSnapshot(identifier, Long.toString(snapshotId));
        } catch (UnsupportedOperationException e) {
            return Optional.empty();
        } catch (IOException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void rollback(Instant instant) throws IOException {
        try (Catalog catalog = catalogLoader.load()) {
            catalog.rollbackTo(identifier, uuid, instant, null);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public SnapshotLoader copyWithBranch(String branch) {
        Identifier branchIdentifier =
                new Identifier(identifier.getDatabaseName(), identifier.getTableName(), branch);
        // A different branch can have its own UUID. Its identity is unknown in this view.
        return new SnapshotLoaderImpl(
                catalogLoader, branchIdentifier, branchIdentifier.equals(identifier) ? uuid : null);
    }
}
