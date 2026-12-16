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
package org.apache.asterix.cloud;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.Collections;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IFileHandle;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.control.nc.io.DefaultDeviceResolver;
import org.apache.hyracks.control.nc.io.IOManager;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A file that allows holes is not uploaded when its local copy ends before its cloud copy, as a page past the local
 * end of the file would read back as whatever the reader's buffer held.
 */
public class LocalCopyLengthTest {
    private static final long LENGTH = 3 * 4096;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private IOManager ioManager;
    private int files;

    @Before
    public void setUp() throws HyracksDataException {
        ioManager = new IOManager(Collections.singletonList(new IODeviceHandle(folder.getRoot(), "workspace")),
                new DefaultDeviceResolver(), 1, 10);
    }

    @After
    public void tearDown() throws IOException {
        ioManager.close();
    }

    @Test
    public void aLocalCopyEndingBeforeItsCloudCopyFailsTheUpload() throws Exception {
        try {
            AbstractCloudIOManager.ensureLocalCopyReachesCloudCopy(ioManager, handle(true, LENGTH - 1), LENGTH);
            Assert.fail("the upload must fail");
        } catch (HyracksDataException e) {
            Assert.assertTrue(String.valueOf(e.getCause()),
                    e.getCause() instanceof IllegalStateException && e.getCause().getMessage().contains(
                            "ends at " + (LENGTH - 1) + " bytes, before its cloud copy, which ends at " + LENGTH));
        }
    }

    @Test
    public void aLocalCopyReachingItsCloudCopyPasses() throws Exception {
        AbstractCloudIOManager.ensureLocalCopyReachesCloudCopy(ioManager, handle(true, LENGTH), LENGTH);
        // a handle opened again has written nothing to cloud storage
        AbstractCloudIOManager.ensureLocalCopyReachesCloudCopy(ioManager, handle(true, LENGTH), 0);
    }

    @Test
    public void aFileThatDoesNotAllowHolesIsNotChecked() throws Exception {
        AbstractCloudIOManager.ensureLocalCopyReachesCloudCopy(ioManager, handle(false, 0), LENGTH);
    }

    private IFileHandle handle(boolean holesAllowed, long localLength) throws IOException {
        FileReference file = ioManager.resolve("component-" + files++);
        Assert.assertTrue(file.getFile().getParentFile().isDirectory() || file.getFile().getParentFile().mkdirs());
        try (RandomAccessFile raf = new RandomAccessFile(file.getFile(), "rw")) {
            raf.setLength(localLength);
        }
        if (holesAllowed) {
            file.setHolesAllowed();
        }
        return new CloudFileHandle(file, null);
    }
}
