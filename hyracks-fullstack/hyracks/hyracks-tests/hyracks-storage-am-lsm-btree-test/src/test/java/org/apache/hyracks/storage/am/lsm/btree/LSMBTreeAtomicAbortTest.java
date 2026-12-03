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
package org.apache.hyracks.storage.am.lsm.btree;

import java.util.Arrays;
import java.util.Collections;
import java.util.Set;
import java.util.TreeSet;

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.hyracks.api.dataflow.value.ISerializerDeserializer;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.dataflow.common.data.marshalling.IntegerSerializerDeserializer;
import org.apache.hyracks.dataflow.common.utils.SerdeUtils;
import org.apache.hyracks.storage.am.btree.OrderedIndexTestContext;
import org.apache.hyracks.storage.am.btree.OrderedIndexTestUtils;
import org.apache.hyracks.storage.am.common.impls.NoOpIndexAccessParameters;
import org.apache.hyracks.storage.am.lsm.btree.impls.LSMBTree;
import org.apache.hyracks.storage.am.lsm.btree.util.LSMBTreeTestContext;
import org.apache.hyracks.storage.am.lsm.btree.util.LSMBTreeTestHarness;
import org.apache.hyracks.storage.am.lsm.btree.utils.LSMBTreeUtil;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIOOperation;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIOOperation.LSMIOOperationStatus;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIndexAccessor;
import org.apache.hyracks.storage.common.buffercache.DebugBufferCache;
import org.apache.hyracks.storage.common.buffercache.IBufferCache;
import org.apache.hyracks.storage.common.compression.file.ICompressedPageWriter;
import org.apache.hyracks.util.trace.ITracer;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * An atomic index's abort must leave no temporary component behind that a later abort trips over.
 */
public class LSMBTreeAtomicAbortTest {
    private static final String INJECTED = "injected failure";
    private static final int NUM_TUPLES = 100;
    private final LSMBTreeTestHarness harness = new LSMBTreeTestHarness();
    private final OrderedIndexTestUtils testUtils = new OrderedIndexTestUtils();
    private final ISerializerDeserializer[] fieldSerdes =
            { IntegerSerializerDeserializer.INSTANCE, IntegerSerializerDeserializer.INSTANCE };
    private FaultyBufferCache bufferCache;
    private OrderedIndexTestContext ctx;
    private LSMBTree index;

    @Before
    public void setUp() throws HyracksDataException {
        harness.setUp();
        bufferCache = new FaultyBufferCache(harness.getDiskBufferCache());
        index = LSMBTreeUtil.createLSMTree(harness.getNCConfig(), harness.getIOManager(),
                harness.getVirtualBufferCaches(), harness.getFileReference(), bufferCache,
                SerdeUtils.serdesToTypeTraits(fieldSerdes), SerdeUtils.serdesToComparatorFactories(fieldSerdes, 1),
                new int[] { 0 }, harness.getBoomFilterFalsePositiveRate(), harness.getMergePolicy(),
                harness.getOperationTracker(), harness.getIOScheduler(), harness.getIOOperationCallbackFactory(),
                harness.getPageWriteCallbackFactory(), true, null, null, null, null, true,
                harness.getMetadataPageManagerFactory(), false, ITracer.NONE,
                harness.getCompressorDecompressorFactory(), true, null, null, true);
        ctx = new LSMBTreeTestContext(fieldSerdes, index, false);
        index.create();
        index.activate();
    }

    @After
    public void tearDown() throws HyracksDataException {
        bufferCache.reset();
        index.deactivate();
        index.destroy();
        harness.tearDown();
    }

    @Test
    public void testAbortAfterFailedDestroy() throws Exception {
        insertAndFlush();
        Set<String> flushedFiles = componentFiles();
        Assert.assertFalse(flushedFiles.isEmpty());

        bufferCache.failDeletes = true;
        assertAbortFails();
        Assert.assertEquals(flushedFiles, componentFiles());
        assertCommitRefused();

        bufferCache.failDeletes = false;
        index.abort();
        Assert.assertEquals(Collections.emptySet(), componentFiles());
        assertCommitsNextStatementOnly();
    }

    @Test
    public void testAbortAfterFailedDeactivate() throws Exception {
        insertAndFlush();
        Set<String> flushedFiles = componentFiles();
        bufferCache.failCloses = true;
        assertAbortFails();
        // the component must not be dropped while its files remain, however often the fault repeats
        assertAbortFails();
        Assert.assertEquals(flushedFiles, componentFiles());

        bufferCache.failCloses = false;
        index.abort();
        Assert.assertEquals(Collections.emptySet(), componentFiles());
        assertCommitsNextStatementOnly();
    }

    @Test
    public void testAbortAfterFailedPurge() throws Exception {
        insertAndFlush();
        Set<String> flushedFiles = componentFiles();
        // fails after the B-tree and the bloom filter are both deactivated, so the retry deactivates them again
        bufferCache.failPurges = true;
        assertAbortFails();
        Assert.assertEquals(flushedFiles, componentFiles());

        bufferCache.failPurges = false;
        index.abort();
        Assert.assertEquals(Collections.emptySet(), componentFiles());
        assertCommitsNextStatementOnly();
    }

    @Test
    public void testCommitRefusedAfterAbortFailedWithError() throws Exception {
        insertAndFlush();
        Set<String> flushedFiles = componentFiles();
        bufferCache.errorOnDeletes = true;
        try {
            index.abort();
            Assert.fail("abort was expected to fail");
        } catch (InjectedError e) {
            // expected: an Error is not collected like an exception, it escapes abort() at once
        }
        Assert.assertEquals(flushedFiles, componentFiles());
        assertCommitRefused();

        bufferCache.errorOnDeletes = false;
        index.abort();
        Assert.assertEquals(Collections.emptySet(), componentFiles());
        assertCommitsNextStatementOnly();
    }

    private void assertAbortFails() {
        try {
            index.abort();
            Assert.fail("abort was expected to fail");
        } catch (Exception e) {
            Assert.assertTrue(e.toString(), ExceptionUtils.getStackTrace(e).contains(INJECTED));
        }
    }

    private void assertCommitRefused() {
        try {
            index.commit();
            Assert.fail("commit was expected to be refused after a failed abort");
        } catch (HyracksDataException e) {
            Assert.assertEquals(0, index.getDiskComponents().size());
        }
    }

    private void assertCommitsNextStatementOnly() throws Exception {
        insertAndFlush();
        index.commit();
        Assert.assertEquals(1, index.getDiskComponents().size());
        // a reload reads every valid component file, so an aborted one left on disk would come back here
        index.deactivate();
        index.activate();
        Assert.assertEquals(1, index.getDiskComponents().size());
    }

    private void insertAndFlush() throws Exception {
        testUtils.insertIntTuples(ctx, NUM_TUPLES, harness.getRandom());
        ILSMIndexAccessor accessor = index.createAccessor(NoOpIndexAccessParameters.INSTANCE);
        ILSMIOOperation flush = accessor.scheduleFlush();
        flush.sync();
        if (flush.getStatus() == LSMIOOperationStatus.FAILURE) {
            throw HyracksDataException.create(flush.getFailure());
        }
    }

    private Set<String> componentFiles() {
        String[] names = harness.getFileReference().getFile().list((dir, name) -> Character.isDigit(name.charAt(0)));
        return names == null ? Collections.emptySet() : new TreeSet<>(Arrays.asList(names));
    }

    private static class FaultyBufferCache extends DebugBufferCache {
        private final IBufferCache delegate;
        private volatile boolean failDeletes;
        private volatile boolean failCloses;
        private volatile boolean failPurges;
        private volatile boolean errorOnDeletes;

        FaultyBufferCache(IBufferCache bufferCache) {
            super(bufferCache);
            delegate = bufferCache;
        }

        @Override
        public ICompressedPageWriter getCompressedPageWriter(int fileId) {
            return delegate.getCompressedPageWriter(fileId);
        }

        void reset() {
            failDeletes = false;
            failCloses = false;
            failPurges = false;
            errorOnDeletes = false;
        }

        @Override
        public void deleteFile(FileReference file) throws HyracksDataException {
            if (failDeletes) {
                // a cloud client failure surfaces unchecked, as the guardian's does
                throw new IllegalStateException(INJECTED + ": delete " + file);
            }
            if (errorOnDeletes) {
                throw new InjectedError(INJECTED + ": delete " + file);
            }
            super.deleteFile(file);
        }

        @Override
        public void closeFile(int fileId) throws HyracksDataException {
            if (failCloses) {
                throw HyracksDataException.create(new RuntimeException(INJECTED + ": close " + fileId));
            }
            super.closeFile(fileId);
        }

        @Override
        public void purgeHandle(int fileId) throws HyracksDataException {
            if (failPurges) {
                throw HyracksDataException.create(new RuntimeException(INJECTED + ": purge " + fileId));
            }
            super.purgeHandle(fileId);
        }
    }

    private static class InjectedError extends Error {
        private static final long serialVersionUID = 1L;

        InjectedError(String message) {
            super(message);
        }
    }
}
