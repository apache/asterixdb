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
package org.apache.hyracks.dataflow.std.test;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.Collections;

import org.apache.hyracks.api.context.IHyracksJobletContext;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.ActivityId;
import org.apache.hyracks.api.dataflow.OperatorDescriptorId;
import org.apache.hyracks.api.dataflow.TaskId;
import org.apache.hyracks.api.io.FileReference;
import org.apache.hyracks.api.io.IIOManager;
import org.apache.hyracks.api.io.IODeviceHandle;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.control.nc.io.DefaultDeviceResolver;
import org.apache.hyracks.control.nc.io.FileHandle;
import org.apache.hyracks.control.nc.io.IOManager;
import org.apache.hyracks.control.nc.io.WorkspaceFileFactory;
import org.apache.hyracks.control.nc.resources.DefaultDeallocatableRegistry;
import org.apache.hyracks.dataflow.std.misc.MaterializerTaskState;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

public class MaterializerTaskStateTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    // What Joblet closes once the last task of the job is gone.
    private final DefaultDeallocatableRegistry jobletResources = new DefaultDeallocatableRegistry();
    private IOManager ioManager;
    private IHyracksTaskContext ctx;
    private FileHandle handle;
    private File file;

    @Before
    public void setUp() throws Exception {
        ioManager = Mockito.spy(
                new IOManager(Collections.singletonList(new IODeviceHandle(folder.getRoot().getAbsoluteFile(), ".")),
                        new DefaultDeviceResolver(), 1, 10));
        Mockito.doAnswer(invocation -> {
            handle = (FileHandle) invocation.callRealMethod();
            file = invocation.<FileReference> getArgument(0).getFile();
            return handle;
        }).when(ioManager).open(ArgumentMatchers.any(), ArgumentMatchers.eq(IIOManager.FileReadWriteMode.READ_WRITE),
                ArgumentMatchers.any());
        WorkspaceFileFactory fileFactory = new WorkspaceFileFactory(jobletResources, ioManager);
        IHyracksJobletContext jobletCtx = Mockito.mock(IHyracksJobletContext.class);
        Mockito.when(jobletCtx.createManagedWorkspaceFile(ArgumentMatchers.any(), ArgumentMatchers.any()))
                .thenAnswer(invocation -> fileFactory.createManagedWorkspaceFile(invocation.getArgument(0),
                        invocation.getArgument(1)));
        Mockito.doAnswer(invocation -> {
            jobletResources.registerDeallocatable(invocation.getArgument(0));
            return null;
        }).when(jobletCtx).registerDeallocatable(ArgumentMatchers.any());
        ctx = Mockito.mock(IHyracksTaskContext.class);
        Mockito.when(ctx.getJobletContext()).thenReturn(jobletCtx);
        Mockito.when(ctx.getIoManager()).thenReturn(ioManager);
    }

    @After
    public void tearDown() throws Exception {
        if (handle != null) {
            handle.close();
        }
        ioManager.close();
    }

    /** A cancelled job may never start the task that was to close a file another task left open for it. */
    @Test
    public void jobEndClosesAWriterNoTaskClosed() throws Exception {
        MaterializerTaskState state = newState();
        state.open(ctx);
        state.appendFrame(ByteBuffer.allocate(32));
        Assert.assertTrue(handle.isOpen());

        jobletResources.close();

        Assert.assertFalse("the run file is still open after its job ended", handle.isOpen());
        Assert.assertFalse("the run file is still on disk after its job ended", file.exists());
    }

    @Test
    public void jobEndToleratesAStateItsTasksAlreadyReleased() throws Exception {
        MaterializerTaskState state = newState();
        state.open(ctx);
        state.close();
        state.deleteFile();
        Assert.assertFalse(handle.isOpen());

        jobletResources.close();

        Assert.assertFalse(handle.isOpen());
        Assert.assertFalse(file.exists());
    }

    private static MaterializerTaskState newState() {
        return new MaterializerTaskState(new JobId(1), new TaskId(new ActivityId(new OperatorDescriptorId(1), 0), 0));
    }
}
