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
package org.apache.asterix.runtime.operators.kmeans;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.asterix.common.vector.VectorSimilarityMetric;
import org.apache.hyracks.api.context.IHyracksJobletContext;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.ActivityId;
import org.apache.hyracks.api.dataflow.IActivity;
import org.apache.hyracks.api.dataflow.IActivityGraphBuilder;
import org.apache.hyracks.api.dataflow.IOperatorNodePushable;
import org.apache.hyracks.api.dataflow.OperatorDescriptorId;
import org.apache.hyracks.api.dataflow.TaskId;
import org.apache.hyracks.api.dataflow.value.IRecordDescriptorProvider;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IFileHandle;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.api.job.JobSpecification;
import org.apache.hyracks.control.nc.io.DefaultDeviceResolver;
import org.apache.hyracks.control.nc.io.FileHandle;
import org.apache.hyracks.control.nc.io.IOManager;
import org.apache.hyracks.control.nc.resources.DefaultDeallocatableRegistry;
import org.apache.hyracks.test.support.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

/**
 * The loops share run files between tasks, so a job cancelled at the wrong moment leaves a file whose closing task
 * never runs, or already ran. The descriptor must then go with the job.
 */
public class KMeansCancelledLoopTest {
    private static final int FRAME_SIZE = 32768;
    private static final int STORE_SEED = 1;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final List<FileHandle> opened = new ArrayList<>();
    // What Joblet closes once the last task of the job is gone.
    private final DefaultDeallocatableRegistry jobletResources = new DefaultDeallocatableRegistry();
    private IOManager ioManager;
    private IHyracksTaskContext ctx;

    @Before
    public void setUp() throws Exception {
        ioManager =
                new IOManager(Collections.singletonList(new IODeviceHandle(folder.getRoot().getAbsoluteFile(), ".")),
                        new DefaultDeviceResolver(), 1, 10) {
                    @Override
                    public IFileHandle open(FileReference fileRef, FileReadWriteMode rwMode, FileSyncMode syncMode)
                            throws HyracksDataException {
                        IFileHandle handle = super.open(fileRef, rwMode, syncMode);
                        opened.add((FileHandle) handle);
                        return handle;
                    }
                };
        IHyracksTaskContext taskCtx = TestUtils.create(FRAME_SIZE, ioManager);
        IHyracksJobletContext jobletCtx = Mockito.spy(taskCtx.getJobletContext());
        Mockito.doAnswer(invocation -> {
            jobletResources.registerDeallocatable(invocation.getArgument(0));
            return null;
        }).when(jobletCtx).registerDeallocatable(ArgumentMatchers.any());
        ctx = Mockito.spy(taskCtx);
        Mockito.doReturn(jobletCtx).when(ctx).getJobletContext();
    }

    @After
    public void tearDown() throws Exception {
        for (FileHandle handle : opened) {
            handle.close();
        }
        ioManager.close();
    }

    /** Cancelled after the seed is stored and before the loop task starts. */
    @Test
    public void thePoolFileIsClosedWhenTheLoopNeverStarts() throws Exception {
        KMeansCostControllerOperatorDescriptor op = new KMeansCostControllerOperatorDescriptor(new JobSpecification(),
                null, null, "loop", false, 0, new int[0], 0, 1, 32, 2, VectorSimilarityMetric.EUCLIDEAN_SQUARED);
        IOperatorNodePushable storeSeed = activities(op).get(STORE_SEED).createPushRuntime(ctx,
                Mockito.mock(IRecordDescriptorProvider.class), 0, 1);
        storeSeed.getInputFrameWriter(0).open();
        storeSeed.getInputFrameWriter(0).close();
        Assert.assertEquals("the store hands the pool file to the loop open", 1, openHandles());

        jobletResources.close();

        Assert.assertEquals(0, openHandles());
    }

    /** The loop's tail can still be storing centroids when the cancelled head destroys the store. */
    @Test
    public void aCentroidSetBegunAfterTheStoreIsDestroyedIsClosed() throws Exception {
        CentroidStore store =
                new CentroidStore.Spilling(new JobId(1), new TaskId(new ActivityId(new OperatorDescriptorId(1), 0), 0));
        store.beginPut(ctx);
        store.endPut();
        store.destroy();
        store.beginPut(ctx);
        Assert.assertEquals(1, openHandles());

        jobletResources.close();

        Assert.assertEquals(0, openHandles());
    }

    private long openHandles() {
        return opened.stream().filter(FileHandle::isOpen).count();
    }

    private static List<IActivity> activities(KMeansCostControllerOperatorDescriptor op) {
        List<IActivity> activities = new ArrayList<>();
        IActivityGraphBuilder builder = Mockito.mock(IActivityGraphBuilder.class);
        Mockito.doAnswer(invocation -> activities.add(invocation.getArgument(1))).when(builder)
                .addActivity(ArgumentMatchers.any(), ArgumentMatchers.any());
        op.contributeActivities(builder);
        return activities;
    }
}
