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
package org.apache.hyracks.storage.common;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertSame;

import java.io.File;
import java.nio.file.Files;
import java.util.Arrays;

import org.apache.commons.io.FileUtils;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.control.nc.io.DefaultDeviceResolver;
import org.apache.hyracks.control.nc.io.IOManager;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Covers {@link FileReference#getWithSuffix}, which replaced rebuilding a sibling path by concatenating onto
 * {@code FileReference#toString()} and passing the result to {@code IIOManager#resolveAbsolutePath}. For any
 * file on a registered device the two must name exactly the same file on exactly the same device.
 */
public class FileReferenceWithSuffixTest {

    private static final String REL = "storage/partition_3/Default/dv/ds/0/idx";
    private File root;
    private IODeviceHandle d1;
    private IODeviceHandle d11;
    private IOManager ioManager;

    @Before
    public void setUp() throws Exception {
        root = Files.createTempDirectory("with-suffix").toFile();
        // mounts where one path is a string prefix of the other: the case device matching gets wrong
        d1 = new IODeviceHandle(new File(root, "1"), "storage");
        d11 = new IODeviceHandle(new File(root, "11"), "storage");
        ioManager = new IOManager(Arrays.asList(d1, d11), new DefaultDeviceResolver(), 2, 10);
    }

    @After
    public void tearDown() throws Exception {
        FileUtils.deleteDirectory(root);
    }

    @Test
    public void namesTheSameFileAsResolvingTheConcatenatedAbsolutePath() throws Exception {
        for (IODeviceHandle device : new IODeviceHandle[] { d1, d11 }) {
            FileReference base = new FileReference(device, REL);
            FileReference before = ioManager.resolveAbsolutePath(base + "_virtual_0");
            FileReference after = base.getWithSuffix("_virtual_0");
            assertEquals(device.getMount().toString(), before, after);
            assertSame(device.getMount().toString(), before.getDeviceHandle(), after.getDeviceHandle());
            assertEquals(device.getMount().toString(), before.getRelativePath(), after.getRelativePath());
        }
    }

    @Test
    public void appendsToTheNameWithoutASeparator() {
        FileReference base = new FileReference(d1, REL);
        FileReference suffixed = base.getWithSuffix("_virtual_0");
        assertEquals(REL + "_virtual_0", suffixed.getRelativePath());
        assertSame(d1, suffixed.getDeviceHandle());
        assertNotEquals("a suffix names a sibling, not a child", base.getChild("_virtual_0"), suffixed);
    }
}
