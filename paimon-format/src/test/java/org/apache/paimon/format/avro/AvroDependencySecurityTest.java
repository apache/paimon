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

package org.apache.paimon.format.avro;

import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.xerial.snappy.Snappy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Regression tests for the parser and codecs embedded by the Avro format. */
class AvroDependencySecurityTest {

    @Test
    void testDeepJsonIsRejectedBeforeSchemaConversion() {
        StringBuilder json = new StringBuilder();
        for (int i = 0; i < 2000; i++) {
            json.append("{\"type\":\"array\",\"items\":");
        }
        json.append("\"int\"");
        for (int i = 0; i < 2000; i++) {
            json.append('}');
        }

        // Reject excessive JSON depth before Avro recursively constructs the schema.
        assertThatThrownBy(() -> new Schema.Parser().parse(json.toString()))
                .isInstanceOf(SchemaParseException.class)
                .hasMessageContaining("depth");
    }

    @Test
    void testSnappyRejectsImplausibleLengthBeforeAllocation() {
        byte[] input = {(byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 4, 0};

        // Avro allocates its output from this result before decoding the block.
        assertThatThrownBy(() -> Snappy.uncompressedLength(input)).isInstanceOf(IOException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"snappy", "zstandard"})
    void testCompressedContainerRoundTrip(String codec) throws IOException {
        Schema schema = Schema.create(Schema.Type.STRING);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try (DataFileWriter<CharSequence> writer =
                new DataFileWriter<>(new GenericDatumWriter<>(schema))) {
            writer.setCodec(CodecFactory.fromString(codec));
            writer.create(schema, output);
            writer.append("format compatibility sample");
        }

        try (DataFileStream<CharSequence> reader =
                new DataFileStream<>(
                        new ByteArrayInputStream(output.toByteArray()),
                        new GenericDatumReader<>(schema))) {
            assertThat(reader.next().toString()).isEqualTo("format compatibility sample");
            assertThat(reader.hasNext()).isFalse();
        }
    }
}
