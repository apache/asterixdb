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

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.util.zip.GZIPOutputStream;

import org.junit.Assert;
import org.junit.Test;

public class WrittenBytesTest {

    @Test
    public void countsEveryFileWritten() throws Exception {
        WrittenBytes written = new WrittenBytes();
        ByteArrayOutputStream first = new ByteArrayOutputStream();
        try (OutputStream out = written.count(first)) {
            out.write(new byte[] { 1, 2, 3 });
            out.write(4);
        }
        ByteArrayOutputStream second = new ByteArrayOutputStream();
        try (OutputStream out = written.count(second)) {
            out.write(new byte[10], 2, 5);
        }
        Assert.assertEquals(first.size() + second.size(), written.get());
        Assert.assertEquals(9, written.get());
    }

    @Test
    public void countsWhatReachesTheDestinationOnClose() throws Exception {
        // a compressor writes its trailer only when closed, and what it writes is the compressed size
        WrittenBytes written = new WrittenBytes();
        ByteArrayOutputStream destination = new ByteArrayOutputStream();
        try (OutputStream out = new GZIPOutputStream(written.count(destination))) {
            out.write(new byte[100_000]);
        }
        Assert.assertEquals(destination.size(), written.get());
        Assert.assertTrue(written.get() < 100_000);
    }
}
