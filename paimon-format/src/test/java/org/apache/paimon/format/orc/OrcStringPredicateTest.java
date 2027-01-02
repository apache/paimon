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

import org.apache.paimon.data.BinaryString;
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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A STRING filter must not prune the files that hold matching rows. String statistics are in UTF-8
 * byte order, but the ORC reader compares them as Java strings, and the two orders differ between
 * supplementary characters such as emoji and U+E000..U+FFFF.
 */
public class OrcStringPredicateTest {

    private static final RowType ROW_TYPE = RowType.of(DataTypes.INT(), DataTypes.STRING());

    private static final String PRIVATE_USE = "\uE000";
    private static final String FULLWIDTH_A = "\uFF21";
    private static final String EMOJI = "\uD83D\uDE00";

    @TempDir java.nio.file.Path tempDir;

    private static int fileCounter;

    @Test
    public void testEqual() throws Exception {
        assertThat(readMatching(builder().equal(1, string(EMOJI)), PRIVATE_USE, EMOJI))
                .isEqualTo(1);
        assertThat(readMatching(builder().equal(1, string(FULLWIDTH_A)), "abc", FULLWIDTH_A, EMOJI))
                .isEqualTo(1);
    }

    @Test
    public void testRangeOperators() throws Exception {
        assertThat(readMatching(builder().lessThan(1, string(EMOJI)), PRIVATE_USE)).isEqualTo(1);
        assertThat(readMatching(builder().lessOrEqual(1, string(EMOJI)), PRIVATE_USE)).isEqualTo(1);
        assertThat(readMatching(builder().greaterThan(1, string(PRIVATE_USE)), EMOJI)).isEqualTo(1);
        assertThat(readMatching(builder().greaterOrEqual(1, string(PRIVATE_USE)), EMOJI))
                .isEqualTo(1);

        Predicate between = builder().between(1, string("aa"), string(EMOJI));
        assertThat(readMatching(between, PRIVATE_USE)).isEqualTo(1);
        // Only the second branch of s < 'aa' OR s > U+E000 matches.
        Predicate range = builder().between(1, string("aa"), string(PRIVATE_USE));
        assertThat(readMatching(range.negate().get(), EMOJI)).isEqualTo(1);
    }

    @Test
    public void testInList() throws Exception {
        // PredicateBuilder#in rewrites a list of at most 20 literals into an OR chain of equals,
        // which never reaches visitIn, so the list has to stay above that limit.
        List<Object> literals = new ArrayList<>();
        for (int i = 0; i <= 20; i++) {
            literals.add(string("value" + i));
        }
        Predicate inAscii = builder().in(1, literals);
        assertThat(inAscii.visit(OrcPredicateFunctionVisitor.VISITOR))
                .hasValueSatisfying(p -> assertThat(p).isInstanceOf(OrcFilters.In.class));
        assertThat(builder().notIn(1, literals).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isPresent();

        literals.add(string(EMOJI));
        Predicate in = builder().in(1, literals);
        assertThat(readMatching(in, PRIVATE_USE, EMOJI)).isEqualTo(1);
        assertThat(in.visit(OrcPredicateFunctionVisitor.VISITOR)).isEmpty();
        assertThat(builder().notIn(1, literals).visit(OrcPredicateFunctionVisitor.VISITOR))
                .isEmpty();
    }

    @Test
    public void testPushdownIsDeclinedOnlyFromTheSurrogatesOn() {
        for (String literal : new String[] {"", "paimon", "\u4E2D\u6587", "\uD7FF"}) {
            Predicate equal = builder().equal(1, string(literal));
            assertThat(equal.visit(OrcPredicateFunctionVisitor.VISITOR)).isPresent();
        }
        // U+10000 begins with U+D800, the lowest char that can sort differently.
        for (String literal : new String[] {"\uD800\uDC00", PRIVATE_USE, "prefix" + FULLWIDTH_A}) {
            Predicate equal = builder().equal(1, string(literal));
            assertThat(equal.visit(OrcPredicateFunctionVisitor.VISITOR)).isEmpty();
        }
    }

    /**
     * Reads the file the way the engine does: push down what ORC accepts, filter the rest itself.
     */
    private int readMatching(Predicate predicate, String... values) throws Exception {
        Path file = writeFile(values);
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

    private Path writeFile(String... values) throws Exception {
        Path file =
                new Path(new Path(tempDir.toString()), "string-filter-" + (fileCounter++) + ".orc");
        FileIO fileIO = LocalFileIO.create();
        Options options = new Options();
        FormatWriterFactory writerFactory =
                new OrcFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024))
                        .createWriterFactory(ROW_TYPE);
        try (org.apache.paimon.fs.PositionOutputStream out = fileIO.newOutputStream(file, false);
                FormatWriter writer = writerFactory.create(out, "none")) {
            for (int i = 0; i < values.length; i++) {
                writer.addElement(GenericRow.of(i, string(values[i])));
            }
        }
        return file;
    }

    private static BinaryString string(String value) {
        return BinaryString.fromString(value);
    }

    private static PredicateBuilder builder() {
        return new PredicateBuilder(ROW_TYPE);
    }
}
