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
package org.apache.hyracks.storage.am.lsm.btree.impls;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyFloat;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;

import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.storage.am.bloomfilter.impls.BloomFilter;
import org.apache.hyracks.storage.am.btree.impls.DiskBTree;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMDiskComponent;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIOOperation;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIOOperation.LSMIOOperationType;
import org.apache.hyracks.storage.am.lsm.common.impls.AbstractLSMIndex;
import org.apache.hyracks.storage.common.ISketchSampler;
import org.apache.hyracks.storage.common.buffercache.IBufferCache;
import org.apache.hyracks.storage.common.buffercache.IPageWriteCallback;
import org.apache.hyracks.storage.common.buffercache.context.IBufferCacheReadContext;
import org.apache.hyracks.storage.common.buffercache.context.IBufferCacheWriteContext;
import org.apache.hyracks.storage.common.buffercache.context.write.DefaultBufferCacheWriteContext;
import org.junit.Test;

/**
 * A row B-tree merge writes its output through the write context the buffer cache gives merges, unless its file must
 * stay complete locally; a flush never does. Both disk component kinds, with and without a bloom filter, are checked.
 */
public class LSMBTreeMergeWriteContextTest {
    private final IBufferCacheWriteContext mergeWriteContext = mock(IBufferCacheWriteContext.class);

    @Test
    public void aMergeWritesThroughTheMergeWriteContext() throws Exception {
        for (boolean withBloomFilter : new boolean[] { false, true }) {
            DiskBTree btree = btree(true);
            createBulkLoader(btree, withBloomFilter, LSMIOOperationType.MERGE);
            verify(btree).createBulkLoader(anyFloat(), anyBoolean(), any(ISketchSampler.class),
                    any(IPageWriteCallback.class), same(mergeWriteContext));
        }
    }

    @Test
    public void aMergeIntoAFileThatMustStayCompleteLocallyWritesLocally() throws Exception {
        for (boolean withBloomFilter : new boolean[] { false, true }) {
            DiskBTree btree = btree(false);
            createBulkLoader(btree, withBloomFilter, LSMIOOperationType.MERGE);
            verify(btree).createBulkLoader(anyFloat(), anyBoolean(), any(ISketchSampler.class),
                    any(IPageWriteCallback.class), same(DefaultBufferCacheWriteContext.INSTANCE));
        }
    }

    @Test
    public void aFlushDoesNotUseTheMergeWriteContext() throws Exception {
        for (boolean withBloomFilter : new boolean[] { false, true }) {
            DiskBTree btree = btree(true);
            createBulkLoader(btree, withBloomFilter, LSMIOOperationType.FLUSH);
            verify(btree, never()).createBulkLoader(anyFloat(), anyBoolean(), any(ISketchSampler.class),
                    any(IPageWriteCallback.class), any(IBufferCacheWriteContext.class));
        }
    }

    private DiskBTree btree(boolean holesAllowed) {
        FileReference file = new FileReference(new IODeviceHandle(new File("."), "."), "btree");
        if (holesAllowed) {
            file.setHolesAllowed();
        }
        IBufferCacheReadContext readContext = mock(IBufferCacheReadContext.class);
        when(readContext.getMergeWriteContext()).thenReturn(mergeWriteContext);
        IBufferCache bufferCache = mock(IBufferCache.class);
        when(bufferCache.getDefaultReadContext()).thenReturn(readContext);
        DiskBTree btree = mock(DiskBTree.class);
        when(btree.getFileReference()).thenReturn(file);
        when(btree.getBufferCache()).thenReturn(bufferCache);
        return btree;
    }

    private static void createBulkLoader(DiskBTree btree, boolean withBloomFilter, LSMIOOperationType type)
            throws Exception {
        AbstractLSMIndex index = mock(AbstractLSMIndex.class);
        ILSMDiskComponent component =
                withBloomFilter ? new LSMBTreeWithBloomFilterDiskComponent(index, btree, mock(BloomFilter.class), null)
                        : new LSMBTreeDiskComponent(index, btree, null);
        ILSMIOOperation operation = mock(ILSMIOOperation.class);
        when(operation.getIOOperationType()).thenReturn(type);
        // no elements expected, so no bloom filter is built
        component.createBulkLoader(null, operation, 1.0f, false, 0L, false, false, false,
                mock(IPageWriteCallback.class));
    }
}
