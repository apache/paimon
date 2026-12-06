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
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexKeyExtractor;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.SortedGlobalIndexer;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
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

    public MultiValueGlobalIndexer(DataField dataField, Options options, boolean forRead) {
        Preconditions.checkArgument(
                dataField.type() instanceof ArrayType,
                "Multivalue index requires an ARRAY column, but column '%s' has type %s.",
                dataField.name(),
                dataField.type());
        this.elementType = ((ArrayType) dataField.type()).getElementType();
        if (forRead && elementType instanceof RowType) {
            this.keyExtractor = null;
            this.indexedChildFieldIds = null;
        } else if (elementType instanceof RowType) {
            RowType row = (RowType) elementType;
            List<DataField> fields = new ArrayList<>();
            Set<Integer> ids = new HashSet<>();
            String optionKey = "fields." + dataField.name() + ".index-options";
            Options childOptions = new Options();
            if (options.get(optionKey) != null) {
                childOptions.setString(optionKey, options.get(optionKey));
            }
            String configured =
                    new CoreOptions(childOptions)
                            .globalIndexOptions(
                                    MultiValueGlobalIndexerFactory.IDENTIFIER, dataField.name())
                            .get(MultiValueGlobalIndexOptions.FIELDS);
            Preconditions.checkArgument(
                    !configured.trim().isEmpty(),
                    "%s must select fields for ARRAY<ROW>",
                    optionKey);
            for (String name : configured.split(",", -1)) {
                name = name.trim();
                Preconditions.checkArgument(
                        row.containsField(name), "Unknown multivalue field '%s'", name);
                DataField field = row.getField(name);
                Preconditions.checkArgument(
                        ids.add(field.id()), "Duplicate multivalue field '%s'", name);
                KeySerializer.create(field.type());
                fields.add(field);
            }
            this.indexedChildFieldIds = fields.stream().mapToInt(DataField::id).toArray();
            this.keyExtractor = new RowElementKeyExtractor(row, fields);

        } else {
            this.indexedChildFieldIds = null;
            this.keyExtractor = new ArrayElementKeyExtractor(elementType);
        }
        this.keySerializer =
                KeySerializer.create(
                        elementType instanceof RowType ? DataTypes.BYTES() : elementType);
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
        return new MultiValueBitmapIndexReader(
                fileReader, files, keySerializer, totalRowCount, executor, elementType);
    }

    static byte[] fieldKey(int fieldId, KeySerializer serializer, Object value) {
        byte[] bytes = serializer.serialize(value);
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
        public DataType keyType() {
            return DataTypes.BYTES();
        }

        @Override
        public void extract(@Nullable Object sourceValue, KeyConsumer consumer) throws IOException {
            if (sourceValue == null) {
                return;
            }
            if (serializers == null) {
                positions =
                        fields.stream()
                                .mapToInt(field -> rowType.getFieldIndexByFieldId(field.id()))
                                .toArray();
                serializers =
                        fields.stream()
                                .map(field -> KeySerializer.create(field.type()))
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
