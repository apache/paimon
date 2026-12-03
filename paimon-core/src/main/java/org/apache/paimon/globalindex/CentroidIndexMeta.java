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

package org.apache.paimon.globalindex;

import org.apache.paimon.fs.Path;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/** Core-owned indexMeta envelope. Ordinary index files keep their original opaque metadata. */
public final class CentroidIndexMeta {
    private static final byte[] MAGIC = {'P', 'A', 'I', 'M', 'C', 'E', 'N', 'T'};
    private static final byte VERSION = 1;
    private static final byte SHARED_VERSION = 2;
    private static final byte ROUTER = 'R';
    private static final byte SHARD = 'S';
    private static final byte BITMAP = 'B';
    private static final byte COVERAGE = 'C';
    private static final int HEADER_SIZE = MAGIC.length + 2 + Integer.BYTES;

    private CentroidIndexMeta() {}

    public static boolean isWrapped(@Nullable byte[] meta) {
        if (meta == null || meta.length < MAGIC.length) {
            return false;
        }
        for (int i = 0; i < MAGIC.length; i++) {
            if (meta[i] != MAGIC[i]) {
                return false;
            }
        }
        return true;
    }

    public static boolean isRoutingModel(IndexFileMeta file) {
        return file.globalIndexMeta() != null && isRoutingModel(file.globalIndexMeta().indexMeta());
    }

    public static boolean isRoutingModel(@Nullable byte[] meta) {
        return isWrapped(meta) && role(meta) == ROUTER;
    }

    /** Whether the router covers a range with no non-null vectors. */
    public static boolean isEmptyRouter(IndexFileMeta file) {
        GlobalIndexMeta meta = file.globalIndexMeta();
        byte[] descriptor = meta == null ? null : meta.indexMeta();
        return file.fileSize() == 0
                && file.rowCount() == 0
                && isRoutingModel(descriptor)
                && ByteBuffer.wrap(descriptor).getInt(MAGIC.length + 2) == 0;
    }

    /** Whether the index definition includes Bitmap fields, even in an all-null range. */
    public static boolean hasBitmapFields(GlobalIndexMeta meta) {
        int[] fields = meta.extraFieldIds();
        return fields != null && fields.length > 0 && isWrapped(meta.indexMeta());
    }

    public static boolean isScalarIndex(IndexFileMeta file) {
        byte[] meta = checkNotNull(file.globalIndexMeta()).indexMeta();
        return isWrapped(meta) && role(meta) == BITMAP;
    }

    public static boolean isShared(@Nullable byte[] meta) {
        if (!isWrapped(meta)) {
            return false;
        }
        role(meta);
        return meta[MAGIC.length] == SHARED_VERSION;
    }

    public static boolean isCoverage(IndexFileMeta file) {
        return isCoverage(checkNotNull(file.globalIndexMeta()).indexMeta());
    }

    public static boolean isCoverage(@Nullable byte[] meta) {
        return isWrapped(meta) && role(meta) == COVERAGE;
    }

    /** Entries whose ranges must be checked against the snapshot used to build their contents. */
    public static boolean isSourceRange(IndexFileMeta file) {
        byte[] meta = checkNotNull(file.globalIndexMeta()).indexMeta();
        return isShared(meta) ? !isRoutingModel(meta) : isRoutingModel(meta);
    }

    /** Shared router and shard ranges are not coverage declarations. */
    public static boolean suppliesCoverage(IndexFileMeta file) {
        return !isShared(checkNotNull(file.globalIndexMeta()).indexMeta()) || isCoverage(file);
    }

    @Nullable
    public static String routerFileName(byte[] meta) {
        if (!isShared(meta)) {
            return null;
        }
        ByteBuffer in = ByteBuffer.wrap(meta);
        in.position(HEADER_SIZE);
        return readRouterFileName(in, role(meta));
    }

    /** Scalar Bitmap files belong to the primary vector index for create and drop operations. */
    public static boolean matchesIndexFields(GlobalIndexMeta meta, List<Integer> fieldIds) {
        return meta.getIndexedFieldIds().equals(fieldIds)
                || (fieldIds.size() == 1
                        && meta.indexFieldId() == fieldIds.get(0)
                        && hasBitmapFields(meta));
    }

    private static byte role(byte[] meta) {
        checkArgument(meta.length >= HEADER_SIZE, "Truncated centroid metadata.");
        byte version = meta[MAGIC.length];
        checkArgument(
                version == VERSION || version == SHARED_VERSION,
                "Unsupported centroid metadata version: %s.",
                version);
        byte role = meta[MAGIC.length + 1];
        checkArgument(
                role == ROUTER
                        || role == SHARD
                        || role == BITMAP
                        || (version == SHARED_VERSION && role == COVERAGE),
                "Invalid centroid file role.");
        return role;
    }

    public static ResultEntry router(ResultEntry file, int nlist) {
        return wrap(file, ROUTER, nlist);
    }

    public static ResultEntry shard(ResultEntry file, int centroid) {
        return wrap(file, SHARD, centroid);
    }

    public static ResultEntry scalarIndex(ResultEntry file, int fieldId) {
        return wrap(file, BITMAP, fieldId);
    }

    /** Reuses the existing native router bytes; only its manifest envelope changes. */
    public static ResultEntry sharedRouter(ResultEntry file, int nlist) {
        checkArgument(nlist > 0, "A shared router must have centroids.");
        return wrapShared(file, ROUTER, nlist, new Path(file.filePath()).getName());
    }

    public static ResultEntry shard(ResultEntry file, int centroid, String routerFileName) {
        return wrapShared(file, SHARD, centroid, routerFileName);
    }

    public static ResultEntry scalarIndex(ResultEntry file, int fieldId, String routerFileName) {
        return wrapShared(file, BITMAP, fieldId, routerFileName);
    }

    /**
     * A zero-byte manifest marker for a completed build range. Its row count is the number of
     * non-null vectors, including zero for an all-null range. No native file is opened for it. A
     * range built before the first non-null vector may have no router reference.
     */
    public static ResultEntry coverage(ResultEntry file, @Nullable String routerFileName) {
        checkArgument(file.meta() == null, "Coverage must not contain a native payload.");
        return wrapShared(file, COVERAGE, 0, routerFileName);
    }

    private static ResultEntry wrapShared(
            ResultEntry file, byte role, int countOrId, @Nullable String routerFileName) {
        checkArgument(countOrId >= 0 && file.rowCount() >= 0, "Invalid centroid descriptor.");
        checkArgument(
                role == COVERAGE || routerFileName != null, "Missing shared router reference.");
        if (routerFileName != null) {
            checkArgument(!routerFileName.isEmpty(), "Empty shared router reference.");
        }
        byte[] reference =
                routerFileName == null
                        ? new byte[0]
                        : routerFileName.getBytes(StandardCharsets.UTF_8);
        byte[] payload = file.meta();
        ByteBuffer out =
                ByteBuffer.allocate(
                        Math.addExact(
                                HEADER_SIZE + Integer.BYTES + reference.length,
                                payload == null ? 0 : payload.length));
        out.put(MAGIC).put(SHARED_VERSION).put(role).putInt(countOrId);
        out.putInt(reference.length).put(reference);
        if (payload != null) {
            out.put(payload);
        }
        return new ResultEntry(file.filePath(), file.rowCount(), out.array());
    }

    @Nullable
    private static String readRouterFileName(ByteBuffer in, byte role) {
        checkArgument(in.remaining() >= Integer.BYTES, "Truncated shared router reference.");
        int length = in.getInt();
        checkArgument(
                length >= 0 && length <= in.remaining(), "Invalid shared router reference length.");
        checkArgument(length > 0 || role == COVERAGE, "Missing shared router reference.");
        byte[] reference = new byte[length];
        in.get(reference);
        return length == 0 ? null : new String(reference, StandardCharsets.UTF_8);
    }

    private static ResultEntry wrap(ResultEntry file, byte role, int countOrId) {
        checkArgument(countOrId >= 0, "Invalid centroid descriptor.");
        byte[] payload = file.meta();
        ByteBuffer out =
                ByteBuffer.allocate(
                        Math.addExact(HEADER_SIZE, payload == null ? 0 : payload.length));
        out.put(MAGIC).put(VERSION).put(role).putInt(countOrId);
        if (payload != null) {
            out.put(payload);
        }
        return new ResultEntry(file.filePath(), file.rowCount(), out.array());
    }

    public static GlobalIndexIOMeta file(IndexFileMeta file, IndexPathFactory paths) {
        return file(
                paths.toPath(file),
                file.fileSize(),
                file.rowCount(),
                checkNotNull(file.globalIndexMeta()).indexMeta(),
                file.globalIndexMeta().rowRange());
    }

    public static GlobalIndexIOMeta file(Path path, long size, long rows, @Nullable byte[] meta) {
        return file(path, size, rows, meta, null);
    }

    private static GlobalIndexIOMeta file(
            Path path, long size, long rows, @Nullable byte[] meta, @Nullable Range range) {
        if (!isWrapped(meta)) {
            return new GlobalIndexIOMeta(path, size, rows, meta);
        }
        byte role = role(meta);
        ByteBuffer in = ByteBuffer.wrap(meta);
        in.position(MAGIC.length + 2);
        int countOrId = in.getInt();
        checkArgument(countOrId >= 0, "Invalid centroid descriptor.");
        boolean shared = isShared(meta);
        String router = shared ? readRouterFileName(in, role) : null;
        byte[] payload = null;
        if (in.hasRemaining()) {
            payload = new byte[in.remaining()];
            in.get(payload);
        }
        checkArgument(
                role != COVERAGE || (countOrId == 0 && size == 0 && payload == null),
                "Invalid shared centroid coverage descriptor.");
        return new CentroidIndexFile(
                path,
                size,
                rows,
                payload,
                role == ROUTER,
                role == BITMAP,
                countOrId,
                role == COVERAGE,
                router,
                shared ? range : null);
    }
}
