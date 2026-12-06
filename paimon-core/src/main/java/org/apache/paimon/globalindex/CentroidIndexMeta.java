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
import java.util.Arrays;
import java.util.List;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/** Core-owned indexMeta envelope. Ordinary index files keep their original opaque metadata. */
public final class CentroidIndexMeta {
    private static final byte[] MAGIC = {'P', 'A', 'I', 'M', 'C', 'E', 'N', 'T'};
    private static final byte VERSION = 1;
    private static final byte VERSION_WITH_FILE_RANGE = 2;
    private static final byte ROUTER = 'R';
    private static final byte SHARD = 'S';
    private static final byte BITMAP = 'B';
    private static final int HEADER_SIZE = MAGIC.length + 2 + Integer.BYTES;
    private static final int FILE_RANGE_HEADER_SIZE = HEADER_SIZE + 2 * Long.BYTES;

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
                version == VERSION || version == VERSION_WITH_FILE_RANGE,
                "Unsupported centroid metadata version: %s.",
                version);
        byte role = meta[MAGIC.length + 1];
        checkArgument(
                role == ROUTER || role == SHARD || role == BITMAP, "Invalid centroid file role.");
        if (version == VERSION_WITH_FILE_RANGE) {
            checkArgument(meta.length >= FILE_RANGE_HEADER_SIZE, "Truncated centroid file range.");
            checkArgument(role != ROUTER, "A centroid router covers the entire index range.");
        }
        return role;
    }

    public static ResultEntry router(ResultEntry file, int nlist) {
        return wrap(file, ROUTER, nlist, 0, 0);
    }

    public static ResultEntry shard(ResultEntry file, int centroid) {
        return shard(file, centroid, 0, 0);
    }

    public static ResultEntry shard(
            ResultEntry file, int centroid, long rowIdOffset, long rowRangeSize) {
        return wrap(file, SHARD, centroid, rowIdOffset, rowRangeSize);
    }

    public static ResultEntry scalarIndex(ResultEntry file, int fieldId) {
        return scalarIndex(file, fieldId, 0, 0);
    }

    public static ResultEntry scalarIndex(
            ResultEntry file, int fieldId, long rowIdOffset, long rowRangeSize) {
        return wrap(file, BITMAP, fieldId, rowIdOffset, rowRangeSize);
    }

    private static ResultEntry wrap(
            ResultEntry file, byte role, int countOrId, long rowIdOffset, long rowRangeSize) {
        return new ResultEntry(
                file.filePath(),
                file.rowCount(),
                descriptor(role, countOrId, rowIdOffset, rowRangeSize, file.meta()));
    }

    private static byte[] descriptor(
            byte role,
            int countOrId,
            long rowIdOffset,
            long rowRangeSize,
            @Nullable byte[] payload) {
        checkArgument(countOrId >= 0, "Invalid centroid descriptor.");
        boolean hasFileRange = rowRangeSize != 0;
        if (hasFileRange) {
            checkFileRange(rowIdOffset, rowRangeSize);
        } else {
            checkArgument(rowIdOffset == 0, "Missing centroid file range.");
        }
        ByteBuffer out =
                ByteBuffer.allocate(
                        Math.addExact(
                                hasFileRange ? FILE_RANGE_HEADER_SIZE : HEADER_SIZE,
                                payload == null ? 0 : payload.length));
        out.put(MAGIC)
                .put(hasFileRange ? VERSION_WITH_FILE_RANGE : VERSION)
                .put(role)
                .putInt(countOrId);
        if (hasFileRange) {
            out.putLong(rowIdOffset).putLong(rowRangeSize);
        }
        if (payload != null) {
            out.put(payload);
        }
        return out.array();
    }

    private static void checkFileRange(long rowIdOffset, long rowRangeSize) {
        checkArgument(
                rowIdOffset >= 0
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
        byte role = role(descriptor);
        if (role != ROUTER && descriptor[MAGIC.length] == VERSION) {
            int countOrId = ByteBuffer.wrap(descriptor).getInt(MAGIC.length + 2);
            descriptor =
                    descriptor(
                            role,
                            countOrId,
                            0,
                            meta.rowRange().count(),
                            Arrays.copyOfRange(descriptor, HEADER_SIZE, descriptor.length));
        }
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
        byte[] descriptor = meta.indexMeta();
        if (!isWrapped(descriptor)
                || role(descriptor) == ROUTER
                || descriptor[MAGIC.length] == VERSION) {
            return range;
        }
        ByteBuffer in = ByteBuffer.wrap(descriptor, HEADER_SIZE, 2 * Long.BYTES);
        long offset = in.getLong();
        long size = in.getLong();
        checkFileRange(offset, size);
        checkArgument(offset + size <= range.count(), "Centroid file range exceeds %s.", range);
        long start = range.from + offset;
        return new Range(start, start + size - 1);
    }

    public static GlobalIndexIOMeta file(IndexFileMeta file, IndexPathFactory paths) {
        GlobalIndexMeta meta = checkNotNull(file.globalIndexMeta());
        GlobalIndexIOMeta entry =
                file(paths.toPath(file), file.fileSize(), file.rowCount(), meta.indexMeta());
        if (entry instanceof CentroidIndexFile) {
            CentroidIndexFile centroid = (CentroidIndexFile) entry;
            checkArgument(
                    centroid.rowIdOffset() + centroid.rowRangeSize() <= meta.rowRange().count(),
                    "Centroid file range exceeds index range %s.",
                    meta.rowRange());
        }
        return entry;
    }

    public static GlobalIndexIOMeta file(Path path, long size, long rows, @Nullable byte[] meta) {
        if (!isWrapped(meta)) {
            return new GlobalIndexIOMeta(path, size, rows, meta);
        }
        byte role = role(meta);
        ByteBuffer in = ByteBuffer.wrap(meta);
        in.position(MAGIC.length + 2);
        int countOrId = in.getInt();
        checkArgument(countOrId >= 0, "Invalid centroid descriptor.");
        long rowIdOffset = 0;
        long rowRangeSize = 0;
        if (meta[MAGIC.length] == VERSION_WITH_FILE_RANGE) {
            rowIdOffset = in.getLong();
            rowRangeSize = in.getLong();
            checkFileRange(rowIdOffset, rowRangeSize);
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
                rowIdOffset,
                rowRangeSize);
    }
}
