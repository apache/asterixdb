/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.asterix.runtime.writer;

import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;

/**
 * Counts the bytes a file writer hands to its destination streams, across every file it writes. Counting at the
 * stream the writer gives its printer, rather than asking the printer, takes in what a printer only produces when a
 * file is closed, such as a compressor's trailer or a Parquet footer, and counts compressed output as written.
 */
public final class WrittenBytes {

    private long total;

    /** @return the given destination stream, counting what is written to it */
    public OutputStream count(OutputStream destination) {
        return new FilterOutputStream(destination) {
            @Override
            public void write(int b) throws IOException {
                out.write(b);
                total++;
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                out.write(b, off, len);
                total += len;
            }
        };
    }

    /** @return the bytes written to every stream counted so far */
    public long get() {
        return total;
    }
}
