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
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Core-owned indexMeta envelope. Ordinary index files keep their original opaque metadata. */
public final class CentroidIndexMeta {
    private static final byte[] MAGIC = {'P', 'A', 'I', 'M', 'C', 'E', 'N', 'T'};
    private static final byte VERSION = 1;
    private static final byte ROUTER = 'R';
    private static final byte SHARD = 'S';
    private static final byte BITMAP = 'B';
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

    public static boolean isShard(@Nullable byte[] meta) {
        return isWrapped(meta) && role(meta) == SHARD;
    }

    /** Shards store a 0- or 4-byte native payload, optionally followed by an 8-byte offset. */
    public static long rowIdOffset(@Nullable byte[] meta) {
        if (!isShard(meta)) {
            return 0;
        }
        int size = meta.length - HEADER_SIZE;
        checkArgument(
                size == 0 || size == 4 || size == 8 || size == 12,
                "Invalid centroid shard payload length.");
        long offset =
                size < Long.BYTES ? 0 : ByteBuffer.wrap(meta).getLong(meta.length - Long.BYTES);
        checkArgument(offset >= 0, "Row ID offset must be nonnegative.");
        return offset;
    }

    /** Updates an appended shard's offset after its batch and router ranges are reassigned. */
    public static byte[] rebaseShard(byte[] descriptor, long newOffset) {
        long oldOffset = rowIdOffset(descriptor);
        checkArgument(oldOffset > 0 && newOffset > 0, "Expected an appended centroid shard.");
        if (oldOffset == newOffset) {
            return descriptor;
        }
        byte[] result = descriptor.clone();
        ByteBuffer.wrap(result).putLong(result.length - Long.BYTES, newOffset);
        return result;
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
        checkArgument(version == VERSION, "Unsupported centroid metadata version: %s.", version);
        byte role = meta[MAGIC.length + 1];
        checkArgument(
                role == ROUTER || role == SHARD || role == BITMAP, "Invalid centroid file role.");
        return role;
    }

    public static ResultEntry router(ResultEntry file, int nlist) {
        return wrap(file, ROUTER, nlist);
    }

    public static ResultEntry shard(ResultEntry file, int centroid) {
        return shard(file, centroid, 0);
    }

    public static ResultEntry shard(ResultEntry file, int centroid, long rowIdOffset) {
        checkArgument(rowIdOffset >= 0, "Row ID offset must be nonnegative.");
        byte[] payload = file.meta();
        int size = payload == null ? 0 : payload.length;
        checkArgument(size == 0 || size == Integer.BYTES, "Invalid centroid shard payload length.");
        if (rowIdOffset != 0) {
            ByteBuffer out = ByteBuffer.allocate(size + Long.BYTES);
            if (payload != null) {
                out.put(payload);
            }
            file =
                    new ResultEntry(
                            file.filePath(), file.rowCount(), out.putLong(rowIdOffset).array());
        }
        return wrap(file, SHARD, centroid);
    }

    public static ResultEntry scalarIndex(ResultEntry file, int fieldId) {
        return wrap(file, BITMAP, fieldId);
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
        GlobalIndexMeta meta = checkNotNull(file.globalIndexMeta());
        return file(
                paths.toPath(file),
                file.fileSize(),
                file.rowCount(),
                meta.indexMeta(),
                meta.rowRange());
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
        long offset = rowIdOffset(meta);
        if (role == SHARD && in.remaining() >= Long.BYTES) {
            in.limit(meta.length - Long.BYTES);
        }
        byte[] payload = null;
        if (in.hasRemaining()) {
            payload = new byte[in.remaining()];
            in.get(payload);
        }
        return new CentroidIndexFile(
                path,
                size,
                rows,
                payload,
                role == ROUTER,
                role == BITMAP,
                countOrId,
                new Range(
                        offset,
                        range == null
                                ? Long.MAX_VALUE
                                : Math.addExact(offset, range.to - range.from)));
    }

    /**
     * Complete router groups, with the router first and each file retaining its actual batch range.
     */
    public static List<List<IndexManifestEntry>> groups(Collection<IndexManifestEntry> entries) {
        // Partition, bucket, type and primary field define an independent centroid index.
        Map<List<Object>, Map<Range, List<IndexManifestEntry>>> definitions = new LinkedHashMap<>();
        for (IndexManifestEntry entry : entries) {
            IndexFileMeta file = entry.indexFile();
            GlobalIndexMeta meta = file.globalIndexMeta();
            if (meta != null && isWrapped(meta.indexMeta())) {
                definitions
                        .computeIfAbsent(
                                Arrays.asList(
                                        entry.partition(),
                                        entry.bucket(),
                                        file.indexType(),
                                        meta.indexFieldId()),
                                ignored -> new LinkedHashMap<>())
                        .computeIfAbsent(meta.rowRange(), ignored -> new ArrayList<>())
                        .add(entry);
            }
        }
        List<List<IndexManifestEntry>> result = new ArrayList<>();
        for (Map<Range, List<IndexManifestEntry>> batches : definitions.values()) {
            List<Range> ranges = new ArrayList<>(batches.keySet());
            ranges.sort(Comparator.comparingLong(range -> range.from));
            long end = -1;
            Map<Long, List<IndexManifestEntry>> models = new LinkedHashMap<>();
            for (Range range : ranges) {
                checkState(range.from > end, "Overlapping centroid batch ranges.");
                end = range.to;
                Long origin = null;
                for (IndexManifestEntry entry : batches.get(range)) {
                    byte[] descriptor = entry.indexFile().globalIndexMeta().indexMeta();
                    if (isRoutingModel(descriptor) || isShard(descriptor)) {
                        long candidate = range.from - rowIdOffset(descriptor);
                        checkState(candidate >= 0, "Invalid centroid row ID offset.");
                        checkState(
                                origin == null || origin == candidate,
                                "Mixed centroid batch offsets.");
                        origin = candidate;
                    }
                }
                checkState(origin != null, "Centroid bitmap batch has no vector files.");
                models.computeIfAbsent(origin, ignored -> new ArrayList<>())
                        .addAll(batches.get(range));
            }
            for (List<IndexManifestEntry> group : models.values()) {
                int router = -1;
                for (int i = 0; i < group.size(); i++) {
                    if (isRoutingModel(group.get(i).indexFile())) {
                        checkState(router == -1, "Multiple centroid routing models.");
                        router = i;
                    }
                }
                checkState(router >= 0, "Missing centroid routing model.");
                Collections.swap(group, 0, router);
                checkState(
                        !isEmptyRouter(group.get(0).indexFile()) || group.size() == 1,
                        "Empty centroid router has dependent files.");
                result.add(group);
            }
        }
        return result;
    }

    /** The generic scalar reader cannot open appended batches without their router. */
    public static List<IndexFileMeta> withoutAppendedBatches(Collection<IndexFileMeta> files) {
        Set<List<Object>> appended = new HashSet<>();
        for (IndexFileMeta file : files) {
            GlobalIndexMeta meta = file.globalIndexMeta();
            if (meta != null && rowIdOffset(meta.indexMeta()) != 0) {
                appended.add(Arrays.asList(file.indexType(), meta.indexFieldId(), meta.rowRange()));
            }
        }
        if (appended.isEmpty()) {
            return new ArrayList<>(files);
        }
        List<IndexFileMeta> result = new ArrayList<>(files.size());
        for (IndexFileMeta file : files) {
            GlobalIndexMeta meta = file.globalIndexMeta();
            if (meta == null
                    || !isWrapped(meta.indexMeta())
                    || !appended.contains(
                            Arrays.asList(
                                    file.indexType(), meta.indexFieldId(), meta.rowRange()))) {
                result.add(file);
            }
        }
        return result;
    }
}
