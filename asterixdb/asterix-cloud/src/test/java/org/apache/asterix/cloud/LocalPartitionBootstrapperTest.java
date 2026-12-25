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

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import org.apache.asterix.common.utils.Partitions;
import org.apache.commons.io.FileUtils;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.control.nc.io.DefaultDeviceResolver;
import org.apache.hyracks.control.nc.io.IOManager;
import org.junit.After;
import org.junit.Test;

/**
 * Covers {@link LocalPartitionBootstrapper#bootstrap}: after a topology change, every on-disk partition
 * directory this node no longer owns is deleted, every one it still owns is kept, and one whose number does
 * not parse is left alone. Runs against real
 * directories and a real {@link IOManager}, so the deletion is the real one.
 */
public class LocalPartitionBootstrapperTest {

    private File mount;

    @After
    public void tearDown() throws Exception {
        if (mount != null) {
            FileUtils.deleteDirectory(mount);
        }
    }

    /** Lays out {@code storage/<dir>} under {@code mount}, one file in each, and bootstraps the node. */
    private File bootstrap(File mountDir, Set<Integer> owned, String... partitionDirs) throws Exception {
        File storage = new File(mountDir, "storage");
        for (String dir : partitionDirs) {
            File d = new File(storage, dir);
            d.mkdirs();
            new File(d, "data").createNewFile();
        }
        IODeviceHandle device = new IODeviceHandle(mountDir, ".");
        IOManager ioManager = new IOManager(Collections.singletonList(device), new DefaultDeviceResolver(), 2, 10);
        // the same shape PersistentLocalResourceRepository#getOnDiskPartitions hands the bootstrapper
        List<FileReference> onDisk = new ArrayList<>();
        for (String dir : partitionDirs) {
            onDisk.add(new FileReference(device, "storage").getChild(dir));
        }
        new LocalPartitionBootstrapper(ioManager).bootstrap(new Partitions(owned), onDisk, false, -1, false);
        return storage;
    }

    @Test
    public void aPartitionThisNodeStillOwnsIsKept() throws Exception {
        mount = Files.createTempDirectory("bootstrap").toFile();
        File storage = bootstrap(mount, Set.of(0, 3), "partition_0", "partition_3");
        assertTrue(new File(storage, "partition_0").exists());
        assertTrue(new File(storage, "partition_3").exists());
    }

    /** The topology-change case: partition 3 moved to another node, which downloads it from the cloud. */
    @Test
    public void aPartitionThisNodeNoLongerOwnsIsDeleted() throws Exception {
        mount = Files.createTempDirectory("bootstrap").toFile();
        File storage = bootstrap(mount, Set.of(0), "partition_0", "partition_3");
        assertTrue(new File(storage, "partition_0").exists());
        assertFalse(new File(storage, "partition_3").exists());
    }

    /**
     * A directory under the storage root that carries the partition prefix but no parseable number, such as an
     * operator's {@code .bak} copy, was not written by storage. It is left in place rather than deleted, while
     * the partition next to it is still handled by ownership.
     */
    @Test
    public void aPartitionDirectoryWhoseNumberDoesNotParseIsKept() throws Exception {
        mount = Files.createTempDirectory("bootstrap").toFile();
        File storage = bootstrap(mount, Set.of(0), "partition_3", "partition_3.bak", "partition_abc");
        assertFalse(new File(storage, "partition_3").exists());
        assertTrue(new File(storage, "partition_3.bak").exists());
        assertTrue(new File(storage, "partition_abc").exists());
    }

    /**
     * The metadata partition directory is {@code partition_-1}. It must read back as {@code METADATA_PARTITION},
     * not as {@code INVALID_PARTITION_ID}, so that ownership decides its fate: kept on the node that owns it.
     */
    @Test
    public void theMetadataPartitionIsKeptWhenThisNodeOwnsIt() throws Exception {
        mount = Files.createTempDirectory("bootstrap").toFile();
        File storage = bootstrap(mount, Set.of(-1, 0), "partition_-1", "partition_0");
        assertTrue(new File(storage, "partition_-1").exists());
        assertTrue(new File(storage, "partition_0").exists());
    }

    /**
     * The other half of the case above, and the one that tells {@code -1} from {@code INVALID_PARTITION_ID}:
     * an unparseable directory is left in place, so only a correctly read {@code partition_-1} is deleted from
     * a node that no longer owns it.
     */
    @Test
    public void theMetadataPartitionIsDeletedWhenThisNodeNoLongerOwnsIt() throws Exception {
        mount = Files.createTempDirectory("bootstrap").toFile();
        File storage = bootstrap(mount, Set.of(0), "partition_-1", "partition_0");
        assertFalse(new File(storage, "partition_-1").exists());
        assertTrue(new File(storage, "partition_0").exists());
    }

    /**
     * The partition number is read from the device-relative path. A device mounted under a directory whose
     * own path contains a {@code storage/partition_<n>} pair must not change which partitions are kept;
     * reading the absolute path instead would read that pair, or reject the path outright.
     */
    @Test
    public void aMountWhosePathLooksLikeAPartitionDoesNotChangeWhatIsKept() throws Exception {
        File base = Files.createTempDirectory("bootstrap").toFile();
        mount = base;
        File oddMount = new File(base, "storage/partition_9");
        oddMount.mkdirs();
        File storage = bootstrap(oddMount, Set.of(0), "partition_0", "partition_3");
        assertTrue(new File(storage, "partition_0").exists());
        assertFalse(new File(storage, "partition_3").exists());
    }
}
