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
package org.apache.asterix.transaction.management.resource;

import static org.apache.asterix.common.utils.StorageConstants.METADATA_PARTITION;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.apache.commons.io.FileUtils;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IIOBulkOperation;
import org.apache.hyracks.api.io.IIOManager;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Covers the two places the repository reads partition numbers off directory names: listing the on-disk
 * partitions, and deleting one. Runs against real directories, so the listing is the real one; only the IO
 * manager is mocked, and only to record what {@link PersistentLocalResourceRepository#deletePartition} hands
 * to the bulk delete.
 */
public class PersistentLocalResourceRepositoryPartitionsTest {

    private File mount;
    private File storage;
    private IIOManager ioManager;
    private final List<FileReference> bulkDeleted = new ArrayList<>();

    @Before
    public void setUp() throws Exception {
        mount = Files.createTempDirectory("repo-partitions").toFile();
        storage = new File(mount, "storage");
        storage.mkdirs();
        ioManager = mock(IIOManager.class);
        when(ioManager.getIODevices()).thenReturn(Collections.singletonList(new IODeviceHandle(mount, ".")));
        IIOBulkOperation bulk = mock(IIOBulkOperation.class);
        doAnswer(inv -> bulkDeleted.add(inv.getArgument(0))).when(bulk).add(any(FileReference.class));
        when(ioManager.createDeleteBulkOperation()).thenReturn(bulk);
    }

    @After
    public void tearDown() throws Exception {
        FileUtils.deleteDirectory(mount);
    }

    private void dirs(String... names) {
        for (String name : names) {
            new File(storage, name).mkdirs();
        }
    }

    private PersistentLocalResourceRepository repository() {
        return new PersistentLocalResourceRepository(ioManager, null, null);
    }

    private static Set<String> names(List<FileReference> refs) {
        Set<String> names = new TreeSet<>();
        for (FileReference ref : refs) {
            names.add(ref.getName());
        }
        return names;
    }

    /**
     * Only entries directly under the storage root whose name starts with {@code partition_} are listed: not
     * nested directories, and nothing outside the storage root. This is what keeps library and other non-storage
     * paths away from the deletion sites.
     */
    @Test
    public void onlyPartitionDirectoriesDirectlyUnderTheStorageRootAreListed() throws Exception {
        dirs("partition_0", "partition_-1", "partition_abc", "partition_3/Default/partition_9", "notapartition");
        new File(mount, "applications/library/storage/partition_5").mkdirs(); // outside the storage root
        assertEquals(Set.of("partition_-1", "partition_0", "partition_3", "partition_abc"),
                names(repository().getOnDiskPartitions()));
    }

    @Test
    public void deletingAPartitionHandsOnlyThatDirectoryToTheBulkDelete() throws Exception {
        dirs("partition_0", "partition_3", "partition_-1", "partition_abc");
        repository().deletePartition(3);
        assertEquals(Set.of("partition_3"), names(bulkDeleted));
    }

    @Test
    public void deletingTheMetadataPartitionDeletesOnlyTheMetadataPartition() throws Exception {
        dirs("partition_0", "partition_-1", "partition_abc");
        repository().deletePartition(METADATA_PARTITION);
        assertEquals(Set.of("partition_-1"), names(bulkDeleted));
    }

    /**
     * The hazard this change exists to prevent. An unparseable directory reads as {@code INVALID_PARTITION_ID},
     * which must never equal a real partition id. Were it {@code -1}, it would equal {@code METADATA_PARTITION}
     * and {@code deletePartition(METADATA_PARTITION)} would delete the unparseable directory. With no metadata
     * directory present, nothing may be deleted at all.
     */
    @Test
    public void deletingTheMetadataPartitionNeverDeletesAnUnparseableDirectory() throws Exception {
        dirs("partition_abc", "partition_");
        repository().deletePartition(METADATA_PARTITION);
        assertEquals(Collections.emptySet(), names(bulkDeleted));
    }
}
