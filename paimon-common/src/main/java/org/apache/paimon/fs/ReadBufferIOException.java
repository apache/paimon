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

package org.apache.paimon.fs;

import java.io.IOException;

/** A stream's read buffer failed before it could supply file data. */
public class ReadBufferIOException extends IOException {

    private static final long serialVersionUID = 1L;

    public ReadBufferIOException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * Hadoop Aliyun OSS reports both an interrupted wait and a failed read-ahead task with the same
     * cause-less IOException. Check its origin to avoid matching unrelated streams.
     */
    public static IOException translateAliyunOssReadBufferFailure(IOException e) {
        if (e.getClass() != IOException.class
                || e.getCause() != null
                || !"Null IO stream".equals(e.getMessage())) {
            return e;
        }
        StackTraceElement[] stack = e.getStackTrace();
        if (stack.length > 0
                && stack[0].getClassName().endsWith(".aliyun.oss.AliyunOSSInputStream")
                && "reopen".equals(stack[0].getMethodName())) {
            return new ReadBufferIOException(
                    "Aliyun OSS read buffer failed to initialize or was interrupted.", e);
        }
        return e;
    }
}
