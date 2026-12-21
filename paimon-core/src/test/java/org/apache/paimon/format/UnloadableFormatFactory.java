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

package org.apache.paimon.format;

import org.apache.paimon.factories.FactoryException;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.types.RowType;

import javax.annotation.Nullable;

import java.util.List;

/**
 * Factory of a JSON {@link FileFormat} for test. Disabling it makes discovery fail as if the format
 * plugin were missing from the classpath.
 */
public class UnloadableFormatFactory implements FileFormatFactory {

    public static final String IDENTIFIER = "unloadable";

    private static volatile boolean loadable = true;

    public static void setLoadable(boolean loadable) {
        UnloadableFormatFactory.loadable = loadable;
    }

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public FileFormat create(FormatContext formatContext) {
        if (!loadable) {
            throw new FactoryException("Could not find any factory for identifier 'unloadable'");
        }
        return new UnloadableFormat();
    }

    private static class UnloadableFormat extends FileFormat {

        private final FileFormat json = FileFormat.fromIdentifier("json", new Options());

        private UnloadableFormat() {
            super(IDENTIFIER);
        }

        @Override
        public FormatReaderFactory createReaderFactory(
                RowType dataSchemaRowType, RowType type, @Nullable List<Predicate> filters) {
            return json.createReaderFactory(dataSchemaRowType, type, filters);
        }

        @Override
        public FormatWriterFactory createWriterFactory(RowType type) {
            return json.createWriterFactory(type);
        }

        @Override
        public void validateDataFields(RowType rowType) {
            json.validateDataFields(rowType);
        }
    }
}
