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

package org.apache.paimon.format.blob;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FileFormatFactory;

/** Factory for {@link AudioFileFormat}. */
public class AudioFileFormatFactory implements FileFormatFactory {

    public static final String IDENTIFIER = "audio";

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public FileFormat create(FormatContext formatContext) {
        int copyBufferSize =
                CoreOptions.checkedBlobCopyBufferSize(
                        formatContext.options().get(CoreOptions.BLOB_COPY_BUFFER_SIZE).getBytes());
        return new AudioFileFormat(
                copyBufferSize, new CoreOptions(formatContext.options()).blobTargetFileSize());
    }
}
