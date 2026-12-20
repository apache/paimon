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

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexerFactory;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.predicate.TextMatch;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.Triple;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/** Core-owned indexMeta envelope. Ordinary index files keep their original opaque metadata. */
public final class CentroidIndexMeta {
    private static final byte[] MAGIC = {'P', 'A', 'I', 'M', 'C', 'E', 'N', 'T'};
    private static final byte VERSION = 1;
    private static final byte ROUTER = 'R';
    private static final byte SHARD = 'S';
    private static final byte BITMAP = 'B';
    private static final byte FULL_TEXT = 'T';
    private static final int FILE_RANGE_POSITION = MAGIC.length + 2 + Integer.BYTES;
    private static final int HEADER_SIZE = FILE_RANGE_POSITION + 2 * Long.BYTES;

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
        GlobalIndexMeta globalMeta = file.globalIndexMeta();
        byte[] meta = globalMeta == null ? null : globalMeta.indexMeta();
        return isWrapped(meta) && role(meta) == ROUTER;
    }

    /** Whether the router has no trained vector model. */
    public static boolean isEmptyRouter(IndexFileMeta file) {
        GlobalIndexMeta meta = file.globalIndexMeta();
        byte[] descriptor = meta == null ? null : meta.indexMeta();
        return file.fileSize() == 0
                && file.rowCount() == 0
                && isWrapped(descriptor)
                && role(descriptor) == ROUTER
                && ByteBuffer.wrap(descriptor).getInt(MAGIC.length + 2) == 0;
    }

    /** Whether the index definition includes scalar fields, even in an all-null range. */
    public static boolean hasScalarFields(GlobalIndexMeta meta) {
        int[] fields = meta.extraFieldIds();
        return fields != null && fields.length > 0 && isWrapped(meta.indexMeta());
    }

    public static boolean isScalarIndex(IndexFileMeta file) {
        byte[] meta = checkNotNull(file.globalIndexMeta()).indexMeta();
        if (!isWrapped(meta)) {
            return false;
        }
        byte role = role(meta);
        return role == BITMAP || role == FULL_TEXT;
    }

    public static boolean isFullTextIndex(IndexFileMeta file) {
        GlobalIndexMeta meta = file.globalIndexMeta();
        return meta != null && isWrapped(meta.indexMeta()) && role(meta.indexMeta()) == FULL_TEXT;
    }

    /** Read the scalar types of one range from its files. Bitmap is the default. */
    public static Map<Integer, String> extraFieldIndexTypes(Iterable<IndexFileMeta> files) {
        Map<Integer, String> types = new HashMap<>();
        for (IndexFileMeta file : files) {
            if (isFullTextIndex(file)) {
                types.put(fieldId(file), TextMatch.INDEX_TYPE);
            } else if (isRoutingModel(file)) {
                readEmptyRangeTypes(file.globalIndexMeta(), types);
            }
        }
        return types;
    }

    private static int fieldId(IndexFileMeta file) {
        return ByteBuffer.wrap(file.globalIndexMeta().indexMeta()).getInt(MAGIC.length + 2);
    }

    // An all-null range has no scalar files to identify the field types. Only in this case,
    // append a zero separator and one role per extra field to the router's metric in the manifest.
    public static byte[] withEmptyRangeTypes(
            byte[] descriptor, int[] fields, Map<Integer, String> types) {
        checkArgument(role(descriptor) == ROUTER, "Expected a centroid router.");
        int end = metricEnd(descriptor);
        if (types.isEmpty()) {
            return end == descriptor.length ? descriptor : Arrays.copyOf(descriptor, end);
        }
        byte[] result = Arrays.copyOf(descriptor, end + 1 + fields.length);
        result[end] = 0;
        for (int i = 0; i < fields.length; i++) {
            result[end + 1 + i] =
                    TextMatch.INDEX_TYPE.equals(types.get(fields[i])) ? FULL_TEXT : BITMAP;
        }
        return result;
    }

    private static int metricEnd(byte[] descriptor) {
        for (int i = HEADER_SIZE; i < descriptor.length; i++) {
            if (descriptor[i] == 0
                    && i + 1 < descriptor.length
                    && (descriptor[i + 1] == BITMAP || descriptor[i + 1] == FULL_TEXT)) {
                return i;
            }
        }
        return descriptor.length;
    }

    private static void readEmptyRangeTypes(GlobalIndexMeta router, Map<Integer, String> types) {
        byte[] descriptor = router.indexMeta();
        int end = metricEnd(descriptor);
        if (end == descriptor.length) {
            return;
        }
        int[] fields = router.extraFieldIds();
        checkArgument(
                fields != null && descriptor.length - end - 1 == fields.length,
                "Invalid centroid scalar field count.");
        for (int i = 0; i < fields.length; i++) {
            byte type = descriptor[end + 1 + i];
            checkArgument(type == BITMAP || type == FULL_TEXT, "Invalid centroid scalar type.");
            if (type == FULL_TEXT) {
                types.put(fields[i], TextMatch.INDEX_TYPE);
            }
        }
    }

    /** Resolve router definitions without relying on manifest entry order. */
    public static final class ScalarFields {
        private final Map<
                        Triple<Pair<BinaryRow, Integer>, Pair<String, Integer>, Range>,
                        Map<Integer, String>>
                byRange = new HashMap<>();

        public ScalarFields(Iterable<IndexManifestEntry> entries) {
            for (IndexManifestEntry entry : entries) {
                if (isFullTextIndex(entry.indexFile())) {
                    byRange.computeIfAbsent(centroidGroup(entry), k -> new HashMap<>())
                            .put(fieldId(entry.indexFile()), TextMatch.INDEX_TYPE);
                }
            }
        }

        public Map<Integer, String> forRouter(IndexManifestEntry router) {
            GlobalIndexMeta meta = router.indexFile().globalIndexMeta();
            if (!hasScalarFields(meta)) {
                return Collections.emptyMap();
            }
            Map<Integer, String> fields = new HashMap<>();
            if (!byRange.isEmpty()) {
                fields.putAll(byRange.getOrDefault(centroidGroup(router), Collections.emptyMap()));
            }
            readEmptyRangeTypes(meta, fields);
            for (int field : meta.extraFieldIds()) {
                fields.putIfAbsent(field, BitmapGlobalIndexerFactory.IDENTIFIER);
            }
            return fields;
        }
    }

    static Triple<Pair<BinaryRow, Integer>, Pair<String, Integer>, Range> centroidGroup(
            IndexManifestEntry entry) {
        GlobalIndexMeta meta = entry.indexFile().globalIndexMeta();
        return Triple.of(
                Pair.of(entry.partition(), entry.bucket()),
                Pair.of(entry.indexFile().indexType(), meta.indexFieldId()),
                meta.rowRange());
    }

    /** Scalar files belong to the primary vector index for create and drop operations. */
    public static boolean matchesIndexFields(GlobalIndexMeta meta, List<Integer> fieldIds) {
        return meta.getIndexedFieldIds().equals(fieldIds)
                || (fieldIds.size() == 1
                        && meta.indexFieldId() == fieldIds.get(0)
                        && hasScalarFields(meta));
    }

    private static byte role(byte[] meta) {
        checkArgument(meta.length >= HEADER_SIZE, "Truncated centroid metadata.");
        byte version = meta[MAGIC.length];
        checkArgument(version == VERSION, "Unsupported centroid metadata version: %s.", version);
        byte role = meta[MAGIC.length + 1];
        checkArgument(
                role == ROUTER || role == SHARD || role == BITMAP || role == FULL_TEXT,
                "Invalid centroid file role.");
        return role;
    }

    public static ResultEntry router(ResultEntry file, int nlist) {
        return wrap(file, ROUTER, nlist, 0, 0);
    }

    public static ResultEntry shard(
            ResultEntry file, int centroid, long rowIdOffset, long rowRangeSize) {
        return wrap(file, SHARD, centroid, rowIdOffset, rowRangeSize);
    }

    public static ResultEntry scalarIndex(
            ResultEntry file, int fieldId, long rowIdOffset, long rowRangeSize) {
        return wrap(file, BITMAP, fieldId, rowIdOffset, rowRangeSize);
    }

    public static ResultEntry fullTextIndex(
            ResultEntry file, int fieldId, long rowIdOffset, long rowRangeSize) {
        return wrap(file, FULL_TEXT, fieldId, rowIdOffset, rowRangeSize);
    }

    private static ResultEntry wrap(
            ResultEntry file, byte role, int countOrId, long rowIdOffset, long rowRangeSize) {
        checkArgument(countOrId >= 0, "Invalid centroid descriptor.");
        checkFileRange(role, rowIdOffset, rowRangeSize);
        byte[] payload = file.meta();
        ByteBuffer out =
                ByteBuffer.allocate(
                        Math.addExact(HEADER_SIZE, payload == null ? 0 : payload.length));
        out.put(MAGIC)
                .put(VERSION)
                .put(role)
                .putInt(countOrId)
                .putLong(rowIdOffset)
                .putLong(rowRangeSize);
        if (payload != null) {
            out.put(payload);
        }
        return new ResultEntry(file.filePath(), file.rowCount(), out.array());
    }

    private static void checkFileRange(byte role, long rowIdOffset, long rowRangeSize) {
        checkArgument(
                role == ROUTER
                        ? rowIdOffset == 0 && rowRangeSize == 0
                        : rowIdOffset >= 0
                                && rowRangeSize > 0
                                && rowIdOffset <= Long.MAX_VALUE - rowRangeSize,
                "Invalid centroid file range: offset %s, size %s.",
                rowIdOffset,
                rowRangeSize);
    }

    /** Keep the file's encoded positions while extending its enclosing index range. */
    public static IndexFileMeta extendRange(IndexFileMeta file, long end) {
        GlobalIndexMeta meta = checkNotNull(file.globalIndexMeta());
        checkArgument(end > meta.rowRangeEnd(), "Centroid index range must be extended.");
        byte[] descriptor = checkNotNull(meta.indexMeta());
        checkArgument(isWrapped(descriptor), "Expected centroid metadata.");
        return new IndexFileMeta(
                file.indexType(),
                file.fileName(),
                file.fileSize(),
                file.rowCount(),
                new GlobalIndexMeta(
                        meta.rowRangeStart(),
                        end,
                        meta.indexFieldId(),
                        meta.extraFieldIds(),
                        descriptor,
                        meta.sourceMeta()),
                file.externalPath());
    }

    /** Source range used to build an index file, within the enclosing manifest range. */
    static Range fileRowRange(GlobalIndexMeta meta) {
        Range range = meta.rowRange();
        byte[] descriptor = checkNotNull(meta.indexMeta());
        byte role = role(descriptor);
        if (role == ROUTER) {
            return range;
        }
        ByteBuffer in = ByteBuffer.wrap(descriptor, FILE_RANGE_POSITION, 2 * Long.BYTES);
        long offset = in.getLong();
        long size = in.getLong();
        checkFileRange(role, offset, size);
        checkArgument(offset + size <= range.count(), "Centroid file range exceeds %s.", range);
        long start = range.from + offset;
        return new Range(start, start + size - 1);
    }

    public static GlobalIndexIOMeta file(IndexFileMeta file, IndexPathFactory paths) {
        GlobalIndexMeta meta = checkNotNull(file.globalIndexMeta());
        GlobalIndexIOMeta entry =
                decode(paths.toPath(file), file.fileSize(), file.rowCount(), meta.indexMeta());
        if (entry instanceof CentroidIndexFile) {
            CentroidIndexFile centroid = (CentroidIndexFile) entry;
            checkArgument(
                    centroid.rowIdOffset() + centroid.rowRangeSize() <= meta.rowRange().count(),
                    "Centroid file range exceeds index range %s.",
                    meta.rowRange());
        }
        return entry;
    }

    public static GlobalIndexIOMeta decode(Path path, long size, long rows, @Nullable byte[] meta) {
        if (!isWrapped(meta)) {
            return new GlobalIndexIOMeta(path, size, rows, meta);
        }
        byte role = role(meta);
        ByteBuffer in = ByteBuffer.wrap(meta);
        in.position(MAGIC.length + 2);
        int countOrId = in.getInt();
        checkArgument(countOrId >= 0, "Invalid centroid descriptor.");
        long rowIdOffset = in.getLong();
        long rowRangeSize = in.getLong();
        checkFileRange(role, rowIdOffset, rowRangeSize);
        if (role == ROUTER) {
            in.limit(metricEnd(meta));
        }
        byte[] payload = null;
        if (in.hasRemaining()) {
            payload = new byte[in.remaining()];
            in.get(payload);
        }
        String scalarType =
                role == BITMAP
                        ? BitmapGlobalIndexerFactory.IDENTIFIER
                        : role == FULL_TEXT ? TextMatch.INDEX_TYPE : null;
        return new CentroidIndexFile(
                path,
                size,
                rows,
                payload,
                role == ROUTER,
                scalarType,
                countOrId,
                rowIdOffset,
                rowRangeSize);
    }
}
