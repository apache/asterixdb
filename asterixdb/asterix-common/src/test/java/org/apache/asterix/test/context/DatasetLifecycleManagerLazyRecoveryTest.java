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
package org.apache.asterix.test.context;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.asterix.common.config.StorageProperties;
import org.apache.asterix.common.context.DatasetLifecycleManager;
import org.apache.asterix.common.context.DatasetResource;
import org.apache.asterix.common.dataflow.DatasetLocalResource;
import org.apache.asterix.common.storage.IIndexCheckpointManagerProvider;
import org.apache.asterix.common.transactions.ILogManager;
import org.apache.asterix.common.transactions.IRecoveryManager;
import org.apache.hyracks.api.application.INCServiceContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IIOManager;
import org.apache.hyracks.storage.am.lsm.btree.dataflow.LSMBTreeLocalResource;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIndex;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMOperationTracker;
import org.apache.hyracks.storage.am.lsm.common.api.IVirtualBufferCache;
import org.apache.hyracks.storage.common.ILocalResourceRepository;
import org.apache.hyracks.storage.common.IResource;
import org.apache.hyracks.storage.common.LocalResource;
import org.apache.hyracks.storage.common.disk.IDiskResourceCacheLockNotifier;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

public class DatasetLifecycleManagerLazyRecoveryTest {
    private static final int DATASET_ID = 101;
    private static final int PARTITION = 0;
    private static final long PRIMARY_ID = 1;
    private static final long SAMPLE_ID = 2;
    private static final String PRIMARY_PATH = "storage/partition_0/Default/dv/ds/0/ds";
    private static final String SAMPLE_PATH = "storage/partition_0/Default/dv/ds/0/sample_idx_1_ds";

    private ILSMIndex primary;
    private ILSMIndex sample;
    private IRecoveryManager recoveryMgr;
    private IDiskResourceCacheLockNotifier lockNotifier;
    private DatasetLifecycleManager dlm;

    @Before
    public void setUp() throws Exception {
        primary = mockIndex(true);
        sample = mockIndex(false);

        IResource primaryResource = Mockito.mock(IResource.class);
        Mockito.when(primaryResource.getPath()).thenReturn(PRIMARY_PATH);
        Mockito.when(primaryResource.createInstance(ArgumentMatchers.any())).thenReturn(primary);
        // a sample index is the only LSM B-tree excluded from local recovery
        LSMBTreeLocalResource sampleResource = Mockito.mock(LSMBTreeLocalResource.class);
        Mockito.when(sampleResource.getPath()).thenReturn(SAMPLE_PATH);
        Mockito.when(sampleResource.isSecondaryNoIncrementalMaintenance()).thenReturn(true);
        Mockito.when(sampleResource.createInstance(ArgumentMatchers.any())).thenReturn(sample);

        Map<Long, LocalResource> resources = new LinkedHashMap<>();
        resources.put(PRIMARY_ID, new LocalResource(PRIMARY_ID, 0, true,
                new DatasetLocalResource(DATASET_ID, PARTITION, primaryResource)));
        resources.put(SAMPLE_ID,
                new LocalResource(SAMPLE_ID, 0, true, new DatasetLocalResource(DATASET_ID, PARTITION, sampleResource)));
        ILocalResourceRepository repository = Mockito.mock(ILocalResourceRepository.class);
        for (LocalResource resource : resources.values()) {
            Mockito.when(repository.get(resource.getPath())).thenReturn(resource);
        }
        Mockito.when(repository.getResources(ArgumentMatchers.any(), ArgumentMatchers.any())).thenReturn(resources);

        IIOManager ioManager = Mockito.mock(IIOManager.class);
        Mockito.when(ioManager.resolve(ArgumentMatchers.anyString())).thenReturn(Mockito.mock(FileReference.class));
        INCServiceContext serviceCtx = Mockito.mock(INCServiceContext.class);
        Mockito.when(serviceCtx.getIoManager()).thenReturn(ioManager);
        StorageProperties storageProperties = Mockito.mock(StorageProperties.class);
        Mockito.when(storageProperties.getMemoryComponentsNum()).thenReturn(2);
        recoveryMgr = Mockito.mock(IRecoveryManager.class);
        Mockito.when(recoveryMgr.isLazyRecoveryEnabled()).thenReturn(true);
        lockNotifier = Mockito.mock(IDiskResourceCacheLockNotifier.class);

        dlm = new DatasetLifecycleManager(serviceCtx, storageProperties, repository, recoveryMgr,
                Mockito.mock(ILogManager.class), Mockito.mock(IVirtualBufferCache.class),
                Mockito.mock(IIndexCheckpointManagerProvider.class), lockNotifier);
    }

    @Test
    public void testFirstOpenOfIndexExcludedFromRecoveryOpensIt() throws Exception {
        dlm.register(SAMPLE_PATH, sample);
        dlm.open(SAMPLE_PATH);

        DatasetResource dsr = dlm.getDatasetLifecycle(DATASET_ID);
        Mockito.verify(sample).activate();
        Assert.assertTrue(dsr.getIndexInfo(SAMPLE_ID).isOpen());
        Assert.assertEquals(1, dsr.getIndexInfo(SAMPLE_ID).getReferenceCount());
        Assert.assertEquals(1, dsr.getDatasetInfo().getReferenceCount());
        Assert.assertEquals(0, dsr.getIndexInfo(PRIMARY_ID).getReferenceCount());
        Mockito.verify(recoveryMgr).recoverIndexes(List.of(primary));
        Assert.assertTrue(dsr.isRecovered(PARTITION));

        dlm.close(SAMPLE_PATH);
        Assert.assertEquals(0, dsr.getIndexInfo(SAMPLE_ID).getReferenceCount());
        Assert.assertEquals(0, dsr.getDatasetInfo().getReferenceCount());
        Mockito.verify(lockNotifier, Mockito.times(2)).onOpen(SAMPLE_ID);
        Mockito.verify(lockNotifier, Mockito.times(2)).onClose(SAMPLE_ID);
    }

    @Test
    public void testFirstOpenOfAnotherIndexLeavesExcludedIndexUnopened() throws Exception {
        dlm.register(PRIMARY_PATH, primary);
        dlm.open(PRIMARY_PATH);

        DatasetResource dsr = dlm.getDatasetLifecycle(DATASET_ID);
        Assert.assertEquals(1, dsr.getIndexInfo(PRIMARY_ID).getReferenceCount());
        Mockito.verify(sample, Mockito.never()).activate();
        Mockito.verify(recoveryMgr).recoverIndexes(List.of(primary));
    }

    @Test
    public void testCloseAfterFailedFirstOpenIsBalanced() throws Exception {
        // the primary is opened before the sample, so recovery fails before it reaches the requested index
        Mockito.doThrow(new HyracksDataException("activate failed")).when(primary).activate();
        dlm.register(SAMPLE_PATH, sample);
        Assert.assertThrows(HyracksDataException.class, () -> dlm.open(SAMPLE_PATH));
        // operators close an index whose open failed
        dlm.close(SAMPLE_PATH);

        DatasetResource dsr = dlm.getDatasetLifecycle(DATASET_ID);
        Assert.assertEquals(0, dsr.getIndexInfo(SAMPLE_ID).getReferenceCount());
        Assert.assertEquals(0, dsr.getDatasetInfo().getReferenceCount());
        Mockito.verify(lockNotifier, Mockito.times(2)).onOpen(SAMPLE_ID);
        Mockito.verify(lockNotifier, Mockito.times(2)).onClose(SAMPLE_ID);
        Mockito.verify(recoveryMgr, Mockito.never()).recoverIndexes(ArgumentMatchers.any());
        Assert.assertFalse(dsr.isRecovered(PARTITION));
    }

    private static ILSMIndex mockIndex(boolean isPrimary) {
        ILSMIndex index = Mockito.mock(ILSMIndex.class);
        Mockito.when(index.isPrimaryIndex()).thenReturn(isPrimary);
        Mockito.when(index.getNumberOfAllMemoryComponents()).thenReturn(2);
        Mockito.when(index.isDurable()).thenReturn(true);
        Mockito.when(index.getOperationTracker()).thenReturn(Mockito.mock(ILSMOperationTracker.class));
        return index;
    }
}
