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
package org.apache.asterix.test.dataflow;

import java.io.File;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.asterix.app.bootstrap.TestNodeController;
import org.apache.asterix.app.bootstrap.TestNodeController.PrimaryIndexInfo;
import org.apache.asterix.app.bootstrap.TestNodeController.SecondaryIndexInfo;
import org.apache.asterix.app.data.gen.RecordTupleGenerator;
import org.apache.asterix.app.nc.NCAppRuntimeContext;
import org.apache.asterix.common.api.IDatasetLifecycleManager;
import org.apache.asterix.common.config.DatasetConfig.DatasetType;
import org.apache.asterix.common.config.DatasetConfig.IndexType;
import org.apache.asterix.common.context.PrimaryIndexOperationTracker;
import org.apache.asterix.common.dataflow.LSMIndexUtil;
import org.apache.asterix.common.metadata.DataverseName;
import org.apache.asterix.common.metadata.MetadataUtil;
import org.apache.asterix.external.util.DataflowUtils;
import org.apache.asterix.metadata.declared.MetadataProvider;
import org.apache.asterix.metadata.entities.Dataset;
import org.apache.asterix.metadata.entities.Index;
import org.apache.asterix.metadata.entities.InternalDatasetDetails;
import org.apache.asterix.metadata.entities.InternalDatasetDetails.PartitioningStrategy;
import org.apache.asterix.metadata.utils.Creator;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.runtime.operators.LSMPrimaryInsertOperatorNodePushable;
import org.apache.asterix.test.base.TestMethodTracer;
import org.apache.asterix.test.common.TestHelper;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hyracks.algebricks.runtime.base.IPushRuntimeFactory;
import org.apache.hyracks.algebricks.runtime.operators.base.SinkRuntimeFactory;
import org.apache.hyracks.api.comm.VSizeFrame;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.dataflow.common.comm.io.FrameTupleAppender;
import org.apache.hyracks.dataflow.std.file.IFileSplitProvider;
import org.apache.hyracks.storage.am.common.api.IIndexDataflowHelper;
import org.apache.hyracks.storage.am.common.dataflow.IndexDataflowHelperFactory;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIndex;
import org.apache.hyracks.storage.am.lsm.common.impls.FlushOperation;
import org.apache.hyracks.storage.am.lsm.common.impls.NoMergePolicyFactory;
import org.apache.hyracks.storage.common.buffercache.IBufferCache;
import org.apache.hyracks.util.OptionalBoolean;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestRule;

/**
 * An aborted atomic statement must leave none of its components behind, and one whose abort fails must not leave
 * the dataset unwritable once the cause of the failure is gone.
 */
public class AtomicAbortRetryTest {
    private static final int PARTITION = 0;
    private static final int NUM_RECORDS = 1000;
    private static TestNodeController nc;
    private static IDatasetLifecycleManager dsLifecycleMgr;
    private static IBufferCache realBufferCache;
    private static final long TIMEOUT_SECONDS = 60;
    private static volatile String failDeletesUnder;
    // while set, a flush writing the first component sequence of a directory waits on the first gate, and one
    // writing any later sequence on the second
    private static volatile FlushGates flushGates;
    private Dataset dataset;
    private Index secondaryIndex;
    private RecordTupleGenerator tupleGenerator;
    private final List<IIndexDataflowHelper> indexHelpers = new ArrayList<>();

    @Rule
    public TestRule watcher = new TestMethodTracer();

    @BeforeClass
    public static void setUp() throws Exception {
        TestHelper.deleteExistingInstanceFiles();
        String configPath = Paths.get(System.getProperty("user.dir"), "src", "test", "resources", "cc.conf").toString();
        nc = new TestNodeController(configPath, false);
        nc.init();
        dsLifecycleMgr = nc.getAppRuntimeContext().getDatasetLifecycleManager();
        // indexes created from here on take their buffer cache from the app context
        NCAppRuntimeContext appCtx = nc.getAppRuntimeContext();
        realBufferCache = appCtx.getBufferCache();
        FieldUtils.writeField(appCtx, "bufferCache", faultyBufferCache(realBufferCache), true);
    }

    @AfterClass
    public static void tearDown() throws Exception {
        FieldUtils.writeField(nc.getAppRuntimeContext(), "bufferCache", realBufferCache, true);
        nc.deInit();
        TestHelper.deleteExistingInstanceFiles();
    }

    @After
    public void destroyIndexes() throws Exception {
        failDeletesUnder = null;
        FlushGates gates = flushGates;
        flushGates = null;
        if (gates != null) {
            gates.first.countDown();
            gates.second.countDown();
        }
        for (IIndexDataflowHelper helper : indexHelpers) {
            helper.destroy();
        }
        indexHelpers.clear();
    }

    @Before
    public void createIndexes() throws Exception {
        DataverseName dvName = DataverseName.createSinglePartName(StorageTestUtils.DATAVERSE_NAME);
        String database = MetadataUtil.databaseFor(dvName);
        dataset = new Dataset(database, dvName, StorageTestUtils.DATASET_NAME, database, dvName,
                StorageTestUtils.DATA_TYPE_NAME, StorageTestUtils.NODE_GROUP_NAME, NoMergePolicyFactory.NAME, null,
                new InternalDatasetDetails(null, PartitioningStrategy.HASH, StorageTestUtils.PARTITIONING_KEYS,
                        StorageTestUtils.PARTITIONING_KEYS, null, Arrays.asList(StorageTestUtils.KEY_TYPES), false,
                        null, null, true),
                null, DatasetType.INTERNAL, StorageTestUtils.DATASET_ID, 0, Creator.DEFAULT_CREATOR) {
            private static final long serialVersionUID = 1L;

            // the atomic commit runtime resolves partitions through a metadata transaction this test has none of
            @Override
            public IPushRuntimeFactory getCommitRuntimeFactory(MetadataProvider metadataProvider,
                    int[] primaryKeyFieldPermutation, boolean isSink) {
                return new SinkRuntimeFactory();
            }
        };
        Assert.assertTrue(dataset.isAtomic());
        PrimaryIndexInfo primaryIndexInfo = StorageTestUtils.createPrimaryIndex(nc, dataset, PARTITION);
        secondaryIndex = new Index(database, dvName, StorageTestUtils.DATASET_NAME, "TestIdx", IndexType.BTREE,
                Collections.singletonList(Collections.singletonList(StorageTestUtils.RECORD_TYPE.getFieldNames()[1])),
                Collections.singletonList(Index.RECORD_INDICATOR), Collections.singletonList(BuiltinType.AINT64), false,
                false, false, 0, OptionalBoolean.of(false), Creator.DEFAULT_CREATOR);
        SecondaryIndexInfo secondaryIndexInfo =
                nc.createSecondaryIndex(primaryIndexInfo, secondaryIndex, StorageTestUtils.STORAGE_MANAGER, PARTITION);
        IHyracksTaskContext ctx = nc.createTestContext(nc.newJobId(), PARTITION, false);
        for (IFileSplitProvider splits : Arrays.asList(secondaryIndexInfo.getFileSplitProvider(),
                primaryIndexInfo.getFileSplitProvider())) {
            indexHelpers.add(new IndexDataflowHelperFactory(nc.getStorageManager(), splits)
                    .create(ctx.getJobletContext().getServiceContext(), PARTITION));
        }
        tupleGenerator = StorageTestUtils.getTupleGenerator();
    }

    @Test
    public void testWritesResumeAfterFailedAbort() throws Exception {
        // prepared and never committed, as when the commit fails: its temporary components stay behind
        LSMPrimaryInsertOperatorNodePushable insertOp = newInsertOp();
        insertOp.open();
        insert(insertOp);
        insertOp.close();

        // clear() aborts the indexes in this order
        List<ILSMIndex> indexes = new ArrayList<>(
                dsLifecycleMgr.getDatasetInfo(dataset.getDatasetId()).getDatasetPartitionOpenIndexes(PARTITION));
        Assert.assertEquals(2, indexes.size());
        File failingDir = new File(indexes.get(0).getIndexIdentifier());
        File otherDir = new File(indexes.get(1).getIndexIdentifier());
        Set<String> failingLeftovers = componentFiles(failingDir);
        Set<String> otherLeftovers = componentFiles(otherDir);
        Assert.assertFalse(failingLeftovers.isEmpty());
        Assert.assertFalse(otherLeftovers.isEmpty());

        failDeletesUnder = failingDir.getAbsolutePath() + File.separator;
        try {
            LSMPrimaryInsertOperatorNodePushable failingOp = newInsertOp();
            try {
                failingOp.open();
                Assert.fail("open was expected to fail to delete the previous statement's components");
            } catch (Exception expected) {
                // the injected delete failure
            } finally {
                failingOp.fail();
                try {
                    failingOp.close();
                } catch (Exception expected) {
                    // the operator aborts again on close, and deletes still fail
                }
            }
            Assert.assertEquals(failingLeftovers, componentFiles(failingDir));
            Assert.assertTrue(Collections.disjoint(otherLeftovers, componentFiles(otherDir)));
        } finally {
            failDeletesUnder = null;
        }

        LSMPrimaryInsertOperatorNodePushable nextOp = newInsertOp();
        nextOp.open();
        insert(nextOp);
        nextOp.close();
        Assert.assertTrue(Collections.disjoint(failingLeftovers, componentFiles(failingDir)));
    }

    @Test(timeout = 300_000)
    public void testFlushScheduledDuringAbortLeavesNothingBehind() throws Exception {
        BlockedAbort abort = abortBlockedOnFlushInFlight();
        // the abort is past the point where it looks for flushes to wait for; memory pressure now asks for another
        requestFlushAsMemoryPressureDoes(abort.primary, abort.opTracker);
        List<FlushOperation> allFlushes = abort.opTracker.getScheduledFlushes();

        abort.gates.first.countDown();
        Assert.assertNull("abort failed", abort.join());

        // a flush the abort did not wait for only finishes now, after the temporary components were destroyed
        abort.awaitFlushes(allFlushes);
        assertNothingLeftBehind(abort.indexes);

        // a hold the abort failed to release would refuse this request too
        LSMPrimaryInsertOperatorNodePushable nextOp = newInsertOp();
        nextOp.open();
        insert(nextOp);
        requestFlushAsMemoryPressureDoes(abort.primary, abort.opTracker);
        List<FlushOperation> afterAbort = abort.opTracker.getScheduledFlushes();
        Assert.assertEquals("a flush requested after the abort was not scheduled", 2, afterAbort.size());
        LSMIndexUtil.waitFor(afterAbort);
        nextOp.close();
    }

    @Test(timeout = 300_000)
    public void testFlushRefusedByFailedAbortIsScheduled() throws Exception {
        BlockedAbort abort = abortBlockedOnFlushInFlight();
        requestFlushAsMemoryPressureDoes(abort.primary, abort.opTracker);
        Assert.assertEquals("a flush was scheduled during the abort", 2, abort.opTracker.getScheduledFlushes().size());

        // as when the task is cancelled: the abort fails before it deletes the memory component, which memory
        // pressure has left unwritable and only a flush can free
        abort.aborter.interrupt();
        Assert.assertNotNull("abort was expected to fail", abort.join());
        List<FlushOperation> allFlushes = abort.opTracker.getScheduledFlushes();
        Assert.assertEquals("the refused flush was not scheduled", 4, allFlushes.size());

        abort.awaitFlushes(allFlushes);

        // the next statement retries the abort
        LSMPrimaryInsertOperatorNodePushable nextOp = newInsertOp();
        nextOp.open();
        assertNothingLeftBehind(abort.indexes);
        insert(nextOp);
        nextOp.close();
    }

    /**
     * Fails a statement while one flush of its records is in flight and more of them are in the next memory
     * component, and returns once its abort is waiting for that flush.
     */
    private BlockedAbort abortBlockedOnFlushInFlight() throws Exception {
        LSMPrimaryInsertOperatorNodePushable insertOp = newInsertOp();
        insertOp.open();
        insert(insertOp);

        List<ILSMIndex> indexes = new ArrayList<>(
                dsLifecycleMgr.getDatasetInfo(dataset.getDatasetId()).getDatasetPartitionOpenIndexes(PARTITION));
        Assert.assertEquals(2, indexes.size());
        ILSMIndex primary = indexes.stream().filter(ILSMIndex::isPrimaryIndex).findFirst().orElseThrow();
        PrimaryIndexOperationTracker opTracker = (PrimaryIndexOperationTracker) primary.getOperationTracker();

        FlushGates gates = new FlushGates();
        flushGates = gates;
        requestFlushAsMemoryPressureDoes(primary, opTracker);
        Assert.assertEquals("the first flush was not scheduled", 2, opTracker.getScheduledFlushes().size());
        insert(insertOp);

        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread aborter = new Thread(() -> {
            try {
                insertOp.fail();
                insertOp.close();
            } catch (Throwable th) {
                failure.set(th);
            }
        }, "aborting-task");
        aborter.start();
        awaitBlockedInClear(aborter);
        return new BlockedAbort(indexes, primary, opTracker, gates, aborter, failure);
    }

    private static void assertNothingLeftBehind(List<ILSMIndex> indexes) throws Exception {
        for (ILSMIndex index : indexes) {
            List<?> temporary = (List<?>) FieldUtils.readField(index, "temporaryDiskComponents", true);
            Assert.assertEquals("temporary components left in " + index, Collections.emptyList(), temporary);
            Assert.assertEquals("component files left in " + index, Collections.emptySet(),
                    componentFiles(new File(index.getIndexIdentifier())));
        }
    }

    /**
     * Mirrors what GlobalVirtualBufferCache does on its own thread when the memory budget is exceeded.
     */
    private static void requestFlushAsMemoryPressureDoes(ILSMIndex primary, PrimaryIndexOperationTracker opTracker)
            throws Exception {
        synchronized (opTracker) {
            Assert.assertFalse(primary.isCurrentMutableComponentEmpty());
            primary.getCurrentMemoryComponent().setUnwritable();
            opTracker.setFlushOnExit(true);
            opTracker.flushIfNeeded();
        }
    }

    private static void awaitBlockedInClear(Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
        while (System.nanoTime() < deadline) {
            if (thread.getState() == Thread.State.WAITING || thread.getState() == Thread.State.TIMED_WAITING) {
                boolean inClear = false;
                boolean inWaitFor = false;
                for (StackTraceElement frame : thread.getStackTrace()) {
                    inClear |= frame.getClassName().equals(PrimaryIndexOperationTracker.class.getName())
                            && frame.getMethodName().equals("clear");
                    inWaitFor |= frame.getClassName().equals(LSMIndexUtil.class.getName())
                            && frame.getMethodName().equals("waitFor");
                }
                if (inClear && inWaitFor) {
                    return;
                }
            }
            if (!thread.isAlive()) {
                Assert.fail("abort finished without waiting for the flush in flight");
            }
            Thread.sleep(10);
        }
        Assert.fail("abort never reached the wait for scheduled flushes");
    }

    private LSMPrimaryInsertOperatorNodePushable newInsertOp() throws Exception {
        IHyracksTaskContext ctx = nc.createTestContext(nc.newJobId(), PARTITION, false);
        return StorageTestUtils.getInsertPipeline(nc, ctx, dataset, secondaryIndex);
    }

    private void insert(LSMPrimaryInsertOperatorNodePushable insertOp) throws Exception {
        FrameTupleAppender tupleAppender =
                new FrameTupleAppender(new VSizeFrame(nc.createTestContext(nc.newJobId(), PARTITION, false)));
        for (int i = 0; i < NUM_RECORDS; i++) {
            DataflowUtils.addTupleToFrame(tupleAppender, tupleGenerator.next(), insertOp);
        }
        if (tupleAppender.getTupleCount() > 0) {
            tupleAppender.write(insertOp, true);
        }
    }

    private static Set<String> componentFiles(File dir) {
        String[] names = dir.list((d, name) -> Character.isDigit(name.charAt(0)));
        return names == null ? Collections.emptySet() : new HashSet<>(Arrays.asList(names));
    }

    private static IBufferCache faultyBufferCache(IBufferCache bufferCache) {
        return (IBufferCache) Proxy.newProxyInstance(IBufferCache.class.getClassLoader(),
                new Class<?>[] { IBufferCache.class }, (proxy, method, args) -> {
                    FlushGates gates = flushGates;
                    if (gates != null && method.getName().equals("createFile") && args[0] instanceof FileReference file
                            && Character.isDigit(file.getName().charAt(0))) {
                        String name = file.getName();
                        String sequence = name.substring(0, name.lastIndexOf('_'));
                        String first = gates.firstSequence.computeIfAbsent(file.getFile().getParent(), d -> sequence);
                        // on a timeout the flush goes ahead: a failure on an IO thread could halt the JVM, where
                        // the test's own assertions fail it cleanly
                        if (!(first.equals(sequence) ? gates.first : gates.second).await(TIMEOUT_SECONDS,
                                TimeUnit.SECONDS)) {
                            gates.timedOut = true;
                        }
                    }
                    String prefix = failDeletesUnder;
                    if (prefix != null && method.getName().equals("deleteFile")
                            && args[0] instanceof FileReference file && file.getAbsolutePath().startsWith(prefix)) {
                        // a cloud client failure surfaces unchecked
                        throw new IllegalStateException("injected failure: delete " + file);
                    }
                    try {
                        return method.invoke(bufferCache, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    private static final class FlushGates {
        final Map<String, String> firstSequence = new ConcurrentHashMap<>();
        final CountDownLatch first = new CountDownLatch(1);
        final CountDownLatch second = new CountDownLatch(1);
        volatile boolean timedOut;
    }

    private record BlockedAbort(List<ILSMIndex> indexes, ILSMIndex primary, PrimaryIndexOperationTracker opTracker,
            FlushGates gates, Thread aborter, AtomicReference<Throwable> failure) {

        /**
         * @return what the abort failed with, or null if it succeeded
         */
        Throwable join() throws InterruptedException {
            aborter.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
            Assert.assertFalse("abort did not finish", aborter.isAlive());
            return failure.get();
        }

        void awaitFlushes(List<FlushOperation> flushes) throws HyracksDataException {
            gates.first.countDown();
            gates.second.countDown();
            LSMIndexUtil.waitFor(flushes);
            Assert.assertFalse("a gated flush timed out", gates.timedOut);
        }
    }
}
