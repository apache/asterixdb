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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.asterix.app.bootstrap.TestNodeController;
import org.apache.asterix.app.bootstrap.TestNodeController.PrimaryIndexInfo;
import org.apache.asterix.app.data.gen.RecordTupleGenerator;
import org.apache.asterix.app.nc.NCAppRuntimeContext;
import org.apache.asterix.common.api.IDatasetLifecycleManager;
import org.apache.asterix.common.config.DatasetConfig.DatasetType;
import org.apache.asterix.common.config.StorageProperties.Option;
import org.apache.asterix.common.metadata.DataverseName;
import org.apache.asterix.common.transactions.ITransactionContext;
import org.apache.asterix.common.transactions.ITransactionManager;
import org.apache.asterix.common.transactions.TransactionOptions;
import org.apache.asterix.external.util.DataflowUtils;
import org.apache.asterix.metadata.entities.Dataset;
import org.apache.asterix.metadata.entities.InternalDatasetDetails;
import org.apache.asterix.metadata.entities.InternalDatasetDetails.PartitioningStrategy;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.operators.LSMPrimaryInsertOperatorNodePushable;
import org.apache.asterix.test.common.TestHelper;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hyracks.api.comm.FixedSizeFrame;
import org.apache.hyracks.api.config.IOption;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.dataflow.common.comm.io.ArrayTupleBuilder;
import org.apache.hyracks.dataflow.common.comm.io.ArrayTupleReference;
import org.apache.hyracks.dataflow.common.comm.io.FrameTupleAppender;
import org.apache.hyracks.dataflow.common.data.accessors.ITupleReference;
import org.apache.hyracks.dataflow.common.utils.TupleUtils;
import org.apache.hyracks.storage.am.common.api.IIndexDataflowHelper;
import org.apache.hyracks.storage.am.common.dataflow.IIndexDataflowHelperFactory;
import org.apache.hyracks.storage.am.common.dataflow.IndexDataflowHelperFactory;
import org.apache.hyracks.storage.am.common.freepage.MutableArrayValueReference;
import org.apache.hyracks.storage.am.common.impls.AbstractTreeIndex;
import org.apache.hyracks.storage.am.common.impls.NoOpIndexAccessParameters;
import org.apache.hyracks.storage.am.lsm.btree.impl.TestLsmBtree;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMDiskComponent;
import org.apache.hyracks.storage.am.lsm.common.api.ILSMIndexAccessor;
import org.apache.hyracks.storage.am.lsm.common.api.IVirtualBufferCache;
import org.apache.hyracks.storage.am.lsm.common.impls.NoMergePolicyFactory;
import org.apache.hyracks.storage.common.buffercache.IBufferCache;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

@RunWith(Parameterized.class)
public class GlobalVirtualBufferCacheTest {
    public static final Logger LOGGER = LogManager.getLogger();
    private static TestNodeController nc;
    private static Dataset dataset;
    private static Dataset filteredDataset;
    private static PrimaryIndexInfo[] primaryIndexInfos;
    private static PrimaryIndexInfo[] filteredPrimaryIndexInfos;
    private static TestLsmBtree[] primaryIndexes;
    private static TestLsmBtree[] filteredPrimaryIndexes;
    private static NCAppRuntimeContext ncAppCtx;
    private static IDatasetLifecycleManager dsLifecycleMgr;

    private static IHyracksTaskContext[] testCtxs;
    private static IHyracksTaskContext[] filteredTestCtxs;
    private static IIndexDataflowHelper[] primaryIndexDataflowHelpers;
    private static IIndexDataflowHelper[] filteredPrimaryIndexDataflowHelpers;
    private static ITransactionContext txnCtx;
    private static ITransactionContext filteredTxnCtx;
    private static RecordTupleGenerator tupleGenerator;

    private static final int NUM_PARTITIONS = 2;
    private static final long GLOBAL_BUDGET = 128 * 1024L;
    private static final long FILTERED_MEMORY_COMPONENT_SIZE = 16 * 1024l;
    // A filtered memory component flushes on writer-exit, not the instant it hits the cap. With concurrent
    // writers a component keeps growing between tripping the cap and the flush firing, so the flushed on-disk
    // size overshoots the 16KB budget by a variable amount (observed up to ~19 disk pages vs a ~14-page mode).
    // An exact-byte bound is therefore fragile. Instead assert the cap's *intent*: filtered components stay
    // within a small multiple of the configured max. Without this cap they would still be bounded, but only by
    // the shared global memory budget (128KB here) like the unfiltered components, which grow much larger
    // (up to ~51 disk pages here). So 2x the cap cleanly separates legitimate concurrent-writer overshoot from a
    // broken per-component cap.
    //
    // Example (16KB per-component cap, 128KB shared global budget, 1KB memory and buffer-cache pages => 1032B
    // on-disk page incl. 8B header):
    //   cap in disk pages         = 16KB / 1024 = 16 pages
    //   typical flushed component ~= 14 pages    = 14 * 1032 = 14448 B  (bulk-load packs tighter than memory)
    //   worst observed overshoot  =  19 pages    = 19 * 1032 = 19608 B  (concurrent writers)
    //   FILTERED_COMPONENT_SIZE_LIMIT = 2 * 16KB = 32768 B  (~31 pages)
    //   => 19608 passes (real overshoot), 52632 would fail (broken cap). On-disk sizes are always a
    //      multiple of 1032, e.g. 2064, 4128, ..., 14448, 15480, 19608.
    private static final long FILTERED_COMPONENT_SIZE_LIMIT = 2L * FILTERED_MEMORY_COMPONENT_SIZE;

    private final int memoryPageSize;
    private final int bufferCachePageSize;
    // On-disk page = configured buffer-cache page + 8B reserved header (IBufferCache.RESERVED_HEADER_BYTES).
    // A component's file length is always a multiple of this.
    private final int diskPageSize;

    public GlobalVirtualBufferCacheTest(int memoryPageSize, int bufferCachePageSize) {
        this.memoryPageSize = memoryPageSize;
        this.bufferCachePageSize = bufferCachePageSize;
        this.diskPageSize = bufferCachePageSize + IBufferCache.RESERVED_HEADER_BYTES;
    }

    @Parameterized.Parameters(name = "memory page {0}, buffer cache page {1}")
    public static Collection<Object[]> pageSizes() {
        return Arrays.asList(new Object[][] { { 1024, 1024 }, { 1024, 2048 }, { 2048, 1024 } });
    }

    @BeforeClass
    public static void setUp() {
        try {
            System.out.println("SetUp: ");
            TestHelper.deleteExistingInstanceFiles();
            String configPath = System.getProperty("user.dir") + File.separator + "src" + File.separator + "test"
                    + File.separator + "resources" + File.separator + "cc.conf";
            nc = new TestNodeController(configPath, false);
        } catch (Throwable e) {
            LOGGER.error(e);
            Assert.fail(e.getMessage());
        }
    }

    @Before
    public void initializeTest() {
        // initialize NC before each test
        try {
            initializeNc();
            initializeTestCtx();
            createIndex();
            readIndex();
            tupleGenerator = StorageTestUtils.getTupleGenerator();
        } catch (Throwable e) {
            LOGGER.error(e);
            Assert.fail(e.getMessage());
        }
    }

    @After
    public void deinitializeTest() {
        try {
            dropIndex();
            // cleanup after each test case
            nc.deInit(true);
            nc.clearOpts();
        } catch (Throwable e) {
            LOGGER.error(e);
            Assert.fail(e.getMessage());
        }
    }

    @Test
    public void testPagesFillGlobalBudget() {
        IVirtualBufferCache vbc = ncAppCtx.getVirtualBufferCache();
        Assert.assertEquals(GLOBAL_BUDGET, (long) vbc.getPageSize() * vbc.getPageBudget());
        Assert.assertEquals(Math.min(memoryPageSize, bufferCachePageSize), vbc.getPageSize());
    }

    @Test
    public void testFlushes() {
        try {
            List<Thread> threads = new ArrayList<>();
            int records = 16 * 1024;
            int threadsPerPartition = 2;
            AtomicReference<Exception> exceptionRef = new AtomicReference<>();
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                for (int t = 0; t < threadsPerPartition; t++) {
                    threads.add(insertRecords(records, p, false, exceptionRef));
                    threads.add(insertRecords(records, p, true, exceptionRef));
                }
            }
            for (Thread thread : threads) {
                thread.join();
            }
            if (exceptionRef.get() != null) {
                exceptionRef.get().printStackTrace();
                Assert.fail("Exception in insert threads: " + exceptionRef.get());
            }
            for (int i = 0; i < NUM_PARTITIONS; i++) {
                List<ILSMDiskComponent> diskComponents = new ArrayList<>(primaryIndexes[i].getDiskComponents());
                Assert.assertFalse(diskComponents.isEmpty());
                Assert.assertTrue(diskComponents.stream().anyMatch(c -> ((AbstractTreeIndex) c.getIndex())
                        .getFileReference().getFile().length() > FILTERED_MEMORY_COMPONENT_SIZE));

                List<ILSMDiskComponent> filteredDiskComponents =
                        new ArrayList<>(filteredPrimaryIndexes[i].getDiskComponents());
                Assert.assertFalse(filteredDiskComponents.isEmpty());

                // Collect exact sizes (and page counts) for debugging
                List<Long> filteredSizes = new ArrayList<>();
                List<Long> filteredPageCounts = new ArrayList<>();
                for (ILSMDiskComponent c : filteredDiskComponents) {
                    long len = ((AbstractTreeIndex) c.getIndex()).getFileReference().getFile().length();
                    filteredSizes.add(len);
                    filteredPageCounts.add(len / diskPageSize);
                }
                List<Long> unfilteredSizes = new ArrayList<>();
                for (ILSMDiskComponent c : diskComponents) {
                    unfilteredSizes.add(((AbstractTreeIndex) c.getIndex()).getFileReference().getFile().length());
                }
                LOGGER.info("Partition {} filtered component page counts (disk page = {}B): {}", i, diskPageSize,
                        filteredPageCounts);

                int cIdx = 0;
                for (ILSMDiskComponent c : filteredDiskComponents) {
                    long fileLength = ((AbstractTreeIndex) c.getIndex()).getFileReference().getFile().length();
                    long pageCount = fileLength / diskPageSize;
                    Assert.assertTrue(
                            "Partition " + i + " Filtered disk component " + cIdx + " length " + fileLength + " ("
                                    + pageCount + " pages) exceeds limit " + FILTERED_COMPONENT_SIZE_LIMIT
                                    + ".\nAll filtered sizes for partition: " + filteredSizes
                                    + ".\nAll filtered page counts for partition: " + filteredPageCounts
                                    + ".\nAll unfiltered sizes for partition: " + unfilteredSizes,
                            fileLength <= FILTERED_COMPONENT_SIZE_LIMIT);
                    cIdx++;
                }
            }

            nc.getTransactionManager().commitTransaction(txnCtx.getTxnId());
            nc.getTransactionManager().commitTransaction(filteredTxnCtx.getTxnId());
            for (int i = 0; i < NUM_PARTITIONS; i++) {
                StorageTestUtils.searchAndAssertCount(nc, dataset, i, threadsPerPartition * records);
            }
        } catch (Throwable e) {
            LOGGER.error("testFlushes failed", e);
            Assert.fail(e.getMessage());
        }
    }

    /**
     * A memory component whose only modification is to its metadata frees next to nothing when flushed, so the
     * global VBC should not flush it to relieve memory held by another index's tuples: with many such components,
     * flushing each in turn produces a disk component per flush while memory stays over budget.
     */
    @Test
    public void testMetadataOnlyComponentNotFlushedWhileTuplesHoldMemory() throws Exception {
        TestLsmBtree metadataOnly = primaryIndexes[1];
        MutableArrayValueReference key = new MutableArrayValueReference("GlobalVBCTestKey".getBytes());
        MutableArrayValueReference value = new MutableArrayValueReference("GlobalVBCTestValue".getBytes());
        primaryIndexDataflowHelpers[1].open();
        try {
            ILSMIndexAccessor accessor = metadataOnly.createAccessor(NoOpIndexAccessParameters.INSTANCE);
            accessor.updateMeta(key, value);
        } finally {
            primaryIndexDataflowHelpers[1].close();
        }
        Assert.assertTrue(metadataOnly.getCurrentMemoryComponent().isModified());
        Assert.assertFalse(metadataOnly.getCurrentMemoryComponent().hasTuples());

        // fill the budget many times over through another index, so that the global VBC flushes repeatedly
        AtomicReference<Exception> exceptionRef = new AtomicReference<>();
        try {
            insertRecords(16 * 1024, 0, false, exceptionRef).join();
            if (exceptionRef.get() != null) {
                throw exceptionRef.get();
            }
        } finally {
            nc.getTransactionManager().commitTransaction(txnCtx.getTxnId());
        }
        Assert.assertTrue("the global VBC should have flushed the index holding tuples",
                primaryIndexes[0].getDiskComponents().size() > 1);
        Assert.assertEquals("the global VBC should not have flushed the metadata-only memory component", 0,
                metadataOnly.getDiskComponents().size());
        Assert.assertTrue(metadataOnly.getCurrentMemoryComponent().isModified());
    }

    private void initializeNc() throws Exception {
        List<Pair<IOption, Object>> opts = new ArrayList<>();
        opts.add(Pair.of(Option.STORAGE_MEMORYCOMPONENT_GLOBALBUDGET, GLOBAL_BUDGET));
        opts.add(Pair.of(Option.STORAGE_MEMORYCOMPONENT_PAGESIZE, memoryPageSize));
        opts.add(Pair.of(Option.STORAGE_BUFFERCACHE_PAGESIZE, bufferCachePageSize));
        opts.add(Pair.of(Option.STORAGE_FILTERED_MEMORYCOMPONENT_MAX_SIZE, FILTERED_MEMORY_COMPONENT_SIZE));
        opts.add(Pair.of(Option.STORAGE_FILTERED_MEMORYCOMPONENT_MAX_SIZE, FILTERED_MEMORY_COMPONENT_SIZE));

        nc.setOpts(opts);

        nc.init(true);
        ncAppCtx = nc.getAppRuntimeContext();
        dsLifecycleMgr = ncAppCtx.getDatasetLifecycleManager();
    }

    private void createIndex() throws Exception {
        DataverseName dvName = DataverseName.createSinglePartName(StorageTestUtils.DATAVERSE_NAME);
        dataset = new TestDataset(dvName, "ds", dvName, StorageTestUtils.DATA_TYPE_NAME,
                StorageTestUtils.NODE_GROUP_NAME, NoMergePolicyFactory.NAME,
                null, new InternalDatasetDetails(null, PartitioningStrategy.HASH, StorageTestUtils.PARTITIONING_KEYS,
                        null, null, null, false, null, null),
                null, DatasetType.INTERNAL, StorageTestUtils.DATASET_ID, 0);

        filteredDataset = new TestDataset(dvName, "filtered_ds", dvName, StorageTestUtils.DATA_TYPE_NAME,
                StorageTestUtils.NODE_GROUP_NAME, NoMergePolicyFactory.NAME, null,
                new InternalDatasetDetails(null, PartitioningStrategy.HASH, StorageTestUtils.PARTITIONING_KEYS, null,
                        null, null, false, 0, Collections.singletonList("value")),
                null, DatasetType.INTERNAL, StorageTestUtils.DATASET_ID + 1, 0);

        primaryIndexInfos = new PrimaryIndexInfo[NUM_PARTITIONS];
        filteredPrimaryIndexInfos = new PrimaryIndexInfo[NUM_PARTITIONS];
        for (int i = 0; i < NUM_PARTITIONS; i++) {
            primaryIndexInfos[i] = StorageTestUtils.createPrimaryIndex(nc, dataset, i);
            filteredPrimaryIndexInfos[i] = StorageTestUtils.createPrimaryIndex(nc, filteredDataset, i);
        }
    }

    private void initializeTestCtx() throws Exception {
        JobId jobId = nc.newJobId();
        JobId filteredJobId = nc.newJobId();

        testCtxs = new IHyracksTaskContext[NUM_PARTITIONS];
        filteredTestCtxs = new IHyracksTaskContext[NUM_PARTITIONS];

        for (int i = 0; i < NUM_PARTITIONS; i++) {
            testCtxs[i] = nc.createTestContext(jobId, i, false);
            filteredTestCtxs[i] = nc.createTestContext(filteredJobId, i, false);
        }
        txnCtx = nc.getTransactionManager().beginTransaction(nc.getTxnJobId(jobId),
                new TransactionOptions(ITransactionManager.AtomicityLevel.ENTITY_LEVEL));
        filteredTxnCtx = nc.getTransactionManager().beginTransaction(nc.getTxnJobId(filteredJobId),
                new TransactionOptions(ITransactionManager.AtomicityLevel.ENTITY_LEVEL));
    }

    private void readIndex() throws HyracksDataException {
        primaryIndexDataflowHelpers = new IIndexDataflowHelper[NUM_PARTITIONS];
        primaryIndexes = new TestLsmBtree[NUM_PARTITIONS];

        filteredPrimaryIndexDataflowHelpers = new IIndexDataflowHelper[NUM_PARTITIONS];
        filteredPrimaryIndexes = new TestLsmBtree[NUM_PARTITIONS];

        for (int i = 0; i < NUM_PARTITIONS; i++) {
            IIndexDataflowHelperFactory factory =
                    new IndexDataflowHelperFactory(nc.getStorageManager(), primaryIndexInfos[i].getFileSplitProvider());
            primaryIndexDataflowHelpers[i] = factory.create(testCtxs[i].getJobletContext().getServiceContext(), i);
            primaryIndexDataflowHelpers[i].open();
            primaryIndexes[i] = (TestLsmBtree) primaryIndexDataflowHelpers[i].getIndexInstance();
            primaryIndexDataflowHelpers[i].close();

            IIndexDataflowHelperFactory filteredFactory = new IndexDataflowHelperFactory(nc.getStorageManager(),
                    filteredPrimaryIndexInfos[i].getFileSplitProvider());
            filteredPrimaryIndexDataflowHelpers[i] =
                    filteredFactory.create(filteredTestCtxs[i].getJobletContext().getServiceContext(), i);
            filteredPrimaryIndexDataflowHelpers[i].open();
            filteredPrimaryIndexes[i] = (TestLsmBtree) filteredPrimaryIndexDataflowHelpers[i].getIndexInstance();
            filteredPrimaryIndexDataflowHelpers[i].close();
        }
    }

    private void dropIndex() throws HyracksDataException {
        for (int i = 0; i < NUM_PARTITIONS; i++) {
            primaryIndexDataflowHelpers[i].destroy();
            filteredPrimaryIndexDataflowHelpers[i].destroy();
        }
    }

    private Thread insertRecords(int records, int partition, boolean filtered, AtomicReference<Exception> exceptionRef)
            throws Exception {
        Thread thread = new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    LSMPrimaryInsertOperatorNodePushable insertOp = filtered ? nc
                            .getInsertPipeline(filteredTestCtxs[partition], filteredDataset, StorageTestUtils.KEY_TYPES,
                                    StorageTestUtils.RECORD_TYPE, StorageTestUtils.META_TYPE,
                                    filteredPrimaryIndexes[partition].getFilterFields(), StorageTestUtils.KEY_INDEXES,
                                    StorageTestUtils.KEY_INDICATORS_LIST, StorageTestUtils.STORAGE_MANAGER, null, null)
                            .getLeft()
                            : nc.getInsertPipeline(testCtxs[partition], dataset, StorageTestUtils.KEY_TYPES,
                                    StorageTestUtils.RECORD_TYPE, StorageTestUtils.META_TYPE, null,
                                    StorageTestUtils.KEY_INDEXES, StorageTestUtils.KEY_INDICATORS_LIST,
                                    StorageTestUtils.STORAGE_MANAGER, null, null).getLeft();
                    insertOp.open();
                    FrameTupleAppender tupleAppender =
                            new FrameTupleAppender(new FixedSizeFrame(ByteBuffer.allocate(512)));

                    ArrayTupleBuilder tupleBuilder = new ArrayTupleBuilder(filtered ? 3 : 2);
                    ArrayTupleReference tupleRef = new ArrayTupleReference();
                    for (int i = 0; i < records; i++) {
                        synchronized (tupleGenerator) {
                            ITupleReference tuple = tupleGenerator.next();
                            TupleUtils.copyTuple(tupleBuilder, tuple, 2);
                            if (filtered) {
                                // append the filter field
                                tupleBuilder.getDataOutput().writeByte(ATypeTag.SERIALIZED_INT64_TYPE_TAG);
                                tupleBuilder.getDataOutput().writeLong(0l);
                                tupleBuilder.addFieldEndOffset();
                            }
                            tupleRef.reset(tupleBuilder.getFieldEndOffsets(), tupleBuilder.getByteArray());
                        }
                        DataflowUtils.addTupleToFrame(tupleAppender, tupleRef, insertOp);
                    }
                    tupleAppender.write(insertOp, true);
                    insertOp.close();
                } catch (Exception e) {
                    e.printStackTrace();
                    exceptionRef.compareAndSet(null, e);
                }
            }
        });
        thread.start();
        return thread;
    }

}
