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
package org.apache.hyracks.storage.am.lsm.rtree;

import java.io.File;
import java.util.HashSet;
import java.util.Set;

import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.control.nc.io.DefaultDeviceResolver;
import org.apache.hyracks.control.nc.io.IOManager;
import org.apache.hyracks.storage.am.btree.impls.BTree;
import org.apache.hyracks.storage.am.common.api.ITreeIndex;
import org.apache.hyracks.storage.am.lsm.common.impls.BTreeFactory;
import org.apache.hyracks.storage.am.lsm.rtree.impls.LSMRTreeFileManager;
import org.apache.hyracks.storage.am.lsm.rtree.util.LSMRTreeTestHarness;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Which files opening an LSM R-tree may delete when its local files are a cache of persisted ones. The files are empty,
 * so the file manager is told that they are valid.
 */
public class LSMRTreeFileManagerTest {
    private static final String[] SUFFIXES = { "r", "b", "f" };
    // the last file of a component to be persisted
    private static final String LAST_SUFFIX = "b";

    private final LSMRTreeTestHarness harness = new LSMRTreeTestHarness();
    private final Set<String> persisted = new HashSet<>();
    private IOManager ioManager;
    private FileReference baseDir;

    @Before
    public void setUp() throws HyracksDataException {
        harness.setUp();
        ioManager = new IOManager(harness.getIOManager().getIODevices(), new DefaultDeviceResolver(), 1, 10) {
            @Override
            public boolean isPersisted(FileReference fileRef) {
                return persisted.contains(fileRef.getFile().getName());
            }
        };
        baseDir = harness.getFileReference();
    }

    @After
    public void tearDown() throws Exception {
        ioManager.delete(baseDir);
        ioManager.close();
        harness.tearDown();
    }

    @Test
    public void deletesInputsOfAMerge() throws Exception {
        createComponent("0_0");
        createComponent("0_1");

        Assert.assertEquals(1, open(ioManager));
        assertExists("0_0", false);
        assertExists("0_1", true);
    }

    @Test
    public void deletesAnIncompleteComponentOnlyIfItIsNotPersisted() throws Exception {
        createComponent("0_0");
        Assert.assertTrue(file("0_0", LAST_SUFFIX).delete());

        persisted.add("0_0_" + LAST_SUFFIX);
        Assert.assertThrows(HyracksDataException.class, () -> open(ioManager));
        Assert.assertTrue(file("0_0", SUFFIXES[0]).exists());

        persisted.clear();
        Assert.assertEquals(0, open(ioManager));
        assertExists("0_0", false);
    }

    private int open(IOManager ioManager) throws HyracksDataException {
        BTreeFactory factory = new BTreeFactory(ioManager, harness.getDiskBufferCache(), null, null, null, null, 0) {
            @Override
            public BTree createIndexInstance(FileReference file) {
                return null;
            }
        };
        LSMRTreeFileManager fileManager = new LSMRTreeFileManager(ioManager, baseDir, factory, factory) {
            @Override
            protected TreeIndexState isValidTreeIndex(ITreeIndex treeIndex) {
                return TreeIndexState.VALID;
            }
        };
        return fileManager.cleanupAndGetValidFiles().size();
    }

    private void createComponent(String sequence) throws Exception {
        for (String suffix : SUFFIXES) {
            File file = file(sequence, suffix);
            Assert.assertTrue(file.getParentFile().isDirectory() || file.getParentFile().mkdirs());
            Assert.assertTrue(file.createNewFile());
        }
    }

    private void assertExists(String sequence, boolean exists) {
        for (String suffix : SUFFIXES) {
            Assert.assertEquals(sequence + "_" + suffix, exists, file(sequence, suffix).exists());
        }
    }

    private File file(String sequence, String suffix) {
        return baseDir.getChild(sequence + "_" + suffix).getFile();
    }
}
