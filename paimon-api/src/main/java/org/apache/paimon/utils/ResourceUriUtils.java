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

package org.apache.paimon.utils;

import org.apache.paimon.shade.guava30.com.google.common.base.Ascii;
import org.apache.paimon.shade.guava30.com.google.common.base.Utf8;

import java.net.URI;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** URI checks shared by resource file metadata and readers. */
public final class ResourceUriUtils {

    private ResourceUriUtils() {}

    /** Rejects file authorities other than an empty authority or ASCII localhost. */
    public static void validateFileAuthority(URI uri) {
        String authority = uri.getRawAuthority();
        checkArgument(
                authority == null || Ascii.equalsIgnoreCase("localhost", authority),
                "Unsupported authority in resource file URI.");
    }

    /** Returns whether each run of percent escapes in a hierarchical URI's path is valid UTF-8. */
    public static boolean hasUtf8Path(URI uri) {
        // Check before URI.getPath() can replace malformed UTF-8 and select a different file.
        String rawPath = uri.getRawPath();
        int pos = rawPath.indexOf('%');
        if (pos < 0) {
            return true;
        }

        byte[] bytes = new byte[(rawPath.length() - pos) / 3];
        while (pos >= 0) {
            int length = 0;
            do {
                int high = Character.digit(rawPath.charAt(pos + 1), 16);
                int low = Character.digit(rawPath.charAt(pos + 2), 16);
                bytes[length++] = (byte) ((high << 4) | low);
                pos += 3;
            } while (pos < rawPath.length() && rawPath.charAt(pos) == '%');
            if (!Utf8.isWellFormed(bytes, 0, length)) {
                return false;
            }
            pos = rawPath.indexOf('%', pos);
        }
        return true;
    }

    /** Creates an error without exposing the resource URI. */
    public static IllegalArgumentException invalidLocalPathEncoding() {
        return new IllegalArgumentException("Local resource path contains invalid UTF-8.");
    }
}
