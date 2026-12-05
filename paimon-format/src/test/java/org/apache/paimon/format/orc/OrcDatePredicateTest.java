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

package org.apache.paimon.format.orc;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.FileFormatFactory;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.FormatWriterFactory;
import org.apache.paimon.format.orc.filter.OrcFilters;
import org.apache.paimon.format.orc.filter.OrcPredicateFunctionVisitor;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.time.LocalDate;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A DATE filter must not prune the files that hold matching rows, including dates before the
 * Julian/Gregorian switchover (1582-10-15).
 */
public class OrcDatePredicateTest {

    private static final RowType ROW_TYPE = RowType.of(DataTypes.INT(), DataTypes.DATE());

    @TempDir java.nio.file.Path tempDir;

    private static int fileCounter;

    @Test
    public void testFilterOnDateBeforeGregorianSwitchover() throws Exception {
        LocalDate ancient = LocalDate.of(1200, 6, 15);
        LocalDate recent = LocalDate.of(2010, 6, 15);

        assertThat(readMatching(equal(ancient), ancient)).isEqualTo(1);
        assertThat(readMatching(equal(recent), ancient)).isZero();
        assertThat(readMatching(equal(recent), recent)).isEqualTo(1);
    }

    @Test
    public void testFilterOnDateBeforeGregorianSwitchoverWithRangeOperators() throws Exception {
        LocalDate ancient = LocalDate.of(1200, 6, 15);
        assertThat(readMatching(greaterOrEqual(ancient), ancient)).isEqualTo(1);
        assertThat(readMatching(lessOrEqual(ancient), ancient)).isEqualTo(1);
        assertThat(readMatching(lessThan(ancient), ancient)).isZero();
    }

    @Test
    public void testInListWithDateBeforeGregorianSwitchover() throws Exception {
        LocalDate ancient = LocalDate.of(1200, 6, 15);
        Predicate predicate =
                new PredicateBuilder(ROW_TYPE)
                        .in(1, Arrays.asList((int) ancient.toEpochDay(), 20000));
        assertThat(readMatching(predicate, ancient)).isEqualTo(1);
    }

    /**
     * Reads the file the way the engine does: push down what ORC accepts, filter the rest itself.
     */
    private int readMatching(Predicate predicate, LocalDate... rows) throws Exception {
        Path file = writeFile(rows);
        FileIO fileIO = LocalFileIO.create();

        List<OrcFilters.Predicate> pushdown =
                predicate
                        .visit(OrcPredicateFunctionVisitor.VISITOR)
                        .map(Collections::singletonList)
                        .orElseGet(Collections::emptyList);
        OrcReaderFactory readerFactory =
                new OrcReaderFactory(
                        new Configuration(false), ROW_TYPE, pushdown, 1024, false, false);

        int matched = 0;
        try (RecordReader<InternalRow> reader =
                readerFactory.createReader(
                        new FormatReaderContext(
                                fileIO, file, fileIO.getFileStatus(file).getLen(), null, null))) {
            RecordReader.RecordIterator<InternalRow> batch;
            while ((batch = reader.readBatch()) != null) {
                InternalRow row;
                while ((row = batch.next()) != null) {
                    if (predicate.test(row)) {
                        matched++;
                    }
                }
                batch.releaseBatch();
            }
        }
        return matched;
    }

    private Path writeFile(LocalDate... rows) throws Exception {
        Path file =
                new Path(new Path(tempDir.toString()), "date-filter-" + (fileCounter++) + ".orc");
        FileIO fileIO = LocalFileIO.create();
        Options options = new Options();
        FormatWriterFactory writerFactory =
                new OrcFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024))
                        .createWriterFactory(ROW_TYPE);
        try (org.apache.paimon.fs.PositionOutputStream out = fileIO.newOutputStream(file, false);
                FormatWriter writer = writerFactory.create(out, "none")) {
            int i = 0;
            for (LocalDate row : rows) {
                writer.addElement(GenericRow.of(i++, (int) row.toEpochDay()));
            }
        }
        return file;
    }

    private static PredicateBuilder builder() {
        return new PredicateBuilder(ROW_TYPE);
    }

    private static Predicate equal(LocalDate date) {
        return builder().equal(1, (int) date.toEpochDay());
    }

    private static Predicate greaterOrEqual(LocalDate date) {
        return builder().greaterOrEqual(1, (int) date.toEpochDay());
    }

    private static Predicate lessOrEqual(LocalDate date) {
        return builder().lessOrEqual(1, (int) date.toEpochDay());
    }

    private static Predicate lessThan(LocalDate date) {
        return builder().lessThan(1, (int) date.toEpochDay());
    }
}
