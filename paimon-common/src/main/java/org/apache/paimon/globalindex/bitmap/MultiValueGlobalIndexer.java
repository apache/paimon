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

package org.apache.paimon.globalindex.bitmap;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.compression.BlockCompressionFactory;
import org.apache.paimon.compression.CompressOptions;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexKeyExtractor;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.SortedGlobalIndexer;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.SortUtil;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;

/** Bitmap-backed multivalue index over the elements of an array column. */
public class MultiValueGlobalIndexer implements SortedGlobalIndexer {

    private final DataType elementType;
    private final int[] indexedChildFieldIds;
    private final KeySerializer keySerializer;
    private final GlobalIndexKeyExtractor keyExtractor;
    private final int dictionaryBlockSize;
    @Nullable private final BlockCompressionFactory compressionFactory;

    public MultiValueGlobalIndexer(DataField dataField, Options options) {
        this(dataField, options, false);
    }

    MultiValueGlobalIndexer(DataField dataField, Options options, boolean forRead) {
        Preconditions.checkArgument(
                dataField.type() instanceof ArrayType,
                "Multivalue index requires an ARRAY column, but column '%s' has type %s.",
                dataField.name(),
                dataField.type());
        this.elementType = ((ArrayType) dataField.type()).getElementType();
        if (forRead && elementType instanceof RowType) {
            this.indexedChildFieldIds = null;
            this.keyExtractor = null;
        } else if (elementType instanceof RowType) {
            RowType row = (RowType) elementType;
            List<DataField> fields = selectedFields(dataField.name(), row, options);
            Preconditions.checkArgument(
                    !fields.isEmpty(),
                    "fields.%s.index-options must select fields for ARRAY<ROW>",
                    dataField.name());
            this.indexedChildFieldIds = fields.stream().mapToInt(DataField::id).sorted().toArray();
            this.keyExtractor = new RowElementKeyExtractor(row, fields);

        } else {
            this.indexedChildFieldIds = null;
            this.keyExtractor = new ArrayElementKeyExtractor(elementType);
        }
        this.keySerializer =
                elementType instanceof RowType
                        ? new BinarySerializer()
                        : KeySerializer.create(elementType);
        this.dictionaryBlockSize =
                (int) options.get(MultiValueGlobalIndexOptions.DICTIONARY_BLOCK_SIZE).getBytes();
        CompressOptions compressOptions =
                new CompressOptions(
                        options.get(MultiValueGlobalIndexOptions.COMPRESSION),
                        options.get(MultiValueGlobalIndexOptions.COMPRESSION_LEVEL));
        this.compressionFactory = BlockCompressionFactory.create(compressOptions);
    }

    @Override
    public GlobalIndexKeyExtractor keyExtractor() {
        return keyExtractor;
    }

    @Override
    public MultiValueBitmapIndexWriter createWriter(GlobalIndexFileWriter fileWriter)
            throws IOException {
        return new MultiValueBitmapIndexWriter(
                fileWriter,
                keySerializer,
                dictionaryBlockSize,
                compressionFactory,
                indexedChildFieldIds);
    }

    @Override
    public GlobalIndexReader createReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> files,
            long totalRowCount,
            @Nullable List<Range> rowRanges,
            ExecutorService executor) {
        return createReader(fileReader, files, totalRowCount, rowRanges, executor, null);
    }

    @Override
    public GlobalIndexReader createReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> files,
            long totalRowCount,
            @Nullable List<Range> rowRanges,
            ExecutorService executor,
            @Nullable GlobalIndexCache sharedCache) {
        return new MultiValueBitmapIndexReader(
                fileReader,
                files,
                keySerializer,
                totalRowCount,
                executor,
                elementType,
                sharedCache);
    }

    /** Resolves the column selector for schema validation and index builds. */
    public static List<DataField> selectedFields(String column, RowType row, Options options) {
        String optionKey = "fields." + column + ".index-options";
        String value = options.get(optionKey);
        if (value == null) {
            return Collections.emptyList();
        }
        Options resolved =
                new CoreOptions(Collections.singletonMap(optionKey, value))
                        .globalIndexOptions(MultiValueGlobalIndexerFactory.IDENTIFIER, column);
        if (!resolved.contains(MultiValueGlobalIndexOptions.FIELDS)) {
            return Collections.emptyList();
        }
        String configured = resolved.get(MultiValueGlobalIndexOptions.FIELDS);
        Preconditions.checkArgument(
                !configured.trim().isEmpty(), "%s must select fields for ARRAY<ROW>", optionKey);
        List<DataField> fields = new ArrayList<>();
        Set<Integer> ids = new HashSet<>();
        for (String name : configured.split(",", -1)) {
            name = name.trim();
            Preconditions.checkArgument(
                    row.containsField(name),
                    "Unknown multivalue field '%s' in %s; update the selector in the same schema change",
                    name,
                    optionKey);
            DataField field = row.getField(name);
            Preconditions.checkArgument(
                    ids.add(field.id()), "Duplicate multivalue field '%s' in %s", name, optionKey);
            try {
                childSerializer(field.type());
            } catch (UnsupportedOperationException e) {
                throw new IllegalArgumentException(
                        "Unsupported multivalue field '"
                                + name
                                + "' in "
                                + optionKey
                                + ": "
                                + field.type(),
                        e);
            }
            fields.add(field);
        }
        return fields;
    }

    static KeySerializer childSerializer(DataType type) {
        switch (type.getTypeRoot()) {
            case BINARY:
            case VARBINARY:
                return new BinarySerializer();
            default:
                return KeySerializer.create(type);
        }
    }

    /** Serializer for binary keys in unsigned byte order. */
    static final class BinarySerializer implements KeySerializer {
        @Override
        public byte[] serialize(Object key) {
            return (byte[]) key;
        }

        @Override
        public Object deserialize(MemorySlice data) {
            return data.copyBytes();
        }

        @Override
        public Comparator<Object> createComparator() {
            return (left, right) -> SortUtil.compareBinary((byte[]) left, (byte[]) right);
        }
    }

    static byte[] fieldKey(int fieldId, KeySerializer serializer, Object value) {
        return fieldKey(fieldId, serializer.serialize(value));
    }

    static byte[] fieldKey(int fieldId, byte[] bytes) {
        return ByteBuffer.allocate(Integer.BYTES + bytes.length).putInt(fieldId).put(bytes).array();
    }

    private static class RowElementKeyExtractor implements GlobalIndexKeyExtractor {
        private static final long serialVersionUID = 1L;
        private final RowType rowType;
        private final List<DataField> fields;
        private transient KeySerializer[] serializers;
        private transient int[] positions;

        private RowElementKeyExtractor(RowType rowType, List<DataField> fields) {
            this.rowType = rowType;
            this.fields = fields;
        }

        @Override
        public boolean localSort() {
            return true;
        }

        @Override
        public DataType keyType() {
            return DataTypes.BYTES();
        }

        @Override
        public void extract(@Nullable Object sourceValue, KeyConsumer consumer) throws IOException {
            if (sourceValue == null) {
                return;
            }
            Preconditions.checkArgument(
                    sourceValue instanceof InternalArray,
                    "Multivalue index expects InternalArray values, but got %s.",
                    sourceValue.getClass().getName());
            if (serializers == null) {
                positions =
                        fields.stream()
                                .mapToInt(field -> rowType.getFieldIndexByFieldId(field.id()))
                                .toArray();
                serializers =
                        fields.stream()
                                .map(field -> childSerializer(field.type()))
                                .toArray(KeySerializer[]::new);
            }
            InternalArray array = (InternalArray) sourceValue;
            for (int i = 0; i < array.size(); i++) {
                if (array.isNullAt(i)) {
                    continue;
                }
                InternalRow row = array.getRow(i, rowType.getFieldCount());
                for (int j = 0; j < fields.size(); j++) {
                    int position = positions[j];
                    if (!row.isNullAt(position)) {
                        DataField field = fields.get(j);
                        consumer.accept(
                                fieldKey(
                                        field.id(),
                                        serializers[j],
                                        InternalRowUtils.get(row, position, field.type())));
                    }
                }
            }
        }
    }

    private static class ArrayElementKeyExtractor implements GlobalIndexKeyExtractor {

        private static final long serialVersionUID = 1L;

        private final DataType elementType;
        private final InternalArray.ElementGetter elementGetter;

        private ArrayElementKeyExtractor(DataType elementType) {
            this.elementType = elementType;
            this.elementGetter = InternalArray.createElementGetter(elementType);
        }

        @Override
        public boolean localSort() {
            return true;
        }

        @Override
        public DataType keyType() {
            return elementType;
        }

        @Override
        public void extract(@Nullable Object sourceValue, KeyConsumer consumer) throws IOException {
            if (sourceValue == null) {
                return;
            }
            Preconditions.checkArgument(
                    sourceValue instanceof InternalArray,
                    "Multivalue index expects InternalArray values, but got %s.",
                    sourceValue.getClass().getName());
            InternalArray array = (InternalArray) sourceValue;
            for (int i = 0; i < array.size(); i++) {
                Object element = elementGetter.getElementOrNull(array, i);
                if (element != null) {
                    consumer.accept(element);
                }
            }
        }
    }
}
