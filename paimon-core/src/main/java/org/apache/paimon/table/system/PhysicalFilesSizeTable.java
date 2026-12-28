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

package org.apache.paimon.table.system;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.ReadonlyTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.ReadOnceTableScan;
import org.apache.paimon.table.source.SingletonSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IteratorRecordReader;
import org.apache.paimon.utils.PhysicalFilesSizeCalculator;
import org.apache.paimon.utils.PhysicalFilesSizeCalculator.PhysicalFilesSize;
import org.apache.paimon.utils.ProjectedRow;

import org.apache.paimon.shade.guava30.com.google.common.collect.Iterators;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;

/** A {@link Table} for showing the size of the physical files a table occupies on storage. */
public class PhysicalFilesSizeTable implements ReadonlyTable {

    private static final long serialVersionUID = 1L;

    public static final String PHYSICAL_FILES_SIZE = "physical_files_size";

    public static final RowType TABLE_TYPE =
            new RowType(
                    Arrays.asList(
                            new DataField(0, "manifest_file_count", new BigIntType(false)),
                            new DataField(1, "manifest_file_size", new BigIntType(false)),
                            new DataField(2, "data_file_count", new BigIntType(false)),
                            new DataField(3, "data_file_size", new BigIntType(false)),
                            new DataField(4, "index_file_count", new BigIntType(false)),
                            new DataField(5, "index_file_size", new BigIntType(false))));

    private final FileStoreTable dataTable;

    public PhysicalFilesSizeTable(FileStoreTable dataTable) {
        this.dataTable = dataTable;
    }

    @Override
    public String name() {
        return dataTable.name() + SYSTEM_TABLE_SPLITTER + PHYSICAL_FILES_SIZE;
    }

    @Override
    public Identifier identifier() {
        return SystemTableLoader.systemTableIdentifier(dataTable, PHYSICAL_FILES_SIZE);
    }

    @Override
    public RowType rowType() {
        return TABLE_TYPE;
    }

    @Override
    public List<String> primaryKeys() {
        return Collections.emptyList();
    }

    @Override
    public FileIO fileIO() {
        return dataTable.fileIO();
    }

    @Override
    public InnerTableScan newScan() {
        return new PhysicalFilesSizeScan();
    }

    @Override
    public InnerTableRead newRead() {
        return new PhysicalFilesSizeRead(dataTable);
    }

    @Override
    public Table copy(Map<String, String> dynamicOptions) {
        return new PhysicalFilesSizeTable(dataTable.copy(dynamicOptions));
    }

    private static class PhysicalFilesSizeScan extends ReadOnceTableScan {

        @Override
        public InnerTableScan withFilter(Predicate predicate) {
            return this;
        }

        @Override
        protected Plan innerPlan() {
            return () -> Collections.singletonList(new PhysicalFilesSizeSplit());
        }
    }

    private static class PhysicalFilesSizeSplit extends SingletonSplit {

        private static final long serialVersionUID = 1L;

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            return o != null && getClass() == o.getClass();
        }

        @Override
        public OptionalLong mergedRowCount() {
            return OptionalLong.empty();
        }
    }

    private static class PhysicalFilesSizeRead implements InnerTableRead {

        private final FileStoreTable dataTable;

        @Nullable private Predicate predicate;
        @Nullable private RowType readType;

        private PhysicalFilesSizeRead(FileStoreTable dataTable) {
            this.dataTable = dataTable;
        }

        @Override
        public InnerTableRead withFilter(Predicate predicate) {
            this.predicate = predicate;
            return this;
        }

        @Override
        public InnerTableRead withReadType(RowType readType) {
            this.readType = readType;
            return this;
        }

        @Override
        public TableRead withIOManager(IOManager ioManager) {
            return this;
        }

        @Override
        public RecordReader<InternalRow> createReader(Split split) {
            if (!(split instanceof PhysicalFilesSizeSplit)) {
                throw new IllegalArgumentException("Unsupported split: " + split.getClass());
            }
            PhysicalFilesSize size;
            try {
                size = new PhysicalFilesSizeCalculator(dataTable).calculate();
            } catch (IOException e) {
                throw new RuntimeException(
                        "Failed to calculate the physical files size of table "
                                + dataTable.location(),
                        e);
            }
            InternalRow row =
                    GenericRow.of(
                            size.manifestFileCount(),
                            size.manifestFileSize(),
                            size.dataFileCount(),
                            size.dataFileSize(),
                            size.indexFileCount(),
                            size.indexFileSize());
            Iterator<InternalRow> rows =
                    predicate != null && !predicate.test(row)
                            ? Collections.emptyIterator()
                            : Collections.singletonList(row).iterator();
            if (readType != null) {
                rows =
                        Iterators.transform(
                                rows, r -> ProjectedRow.from(readType, TABLE_TYPE).replaceRow(r));
            }
            return new IteratorRecordReader<>(rows);
        }
    }
}
