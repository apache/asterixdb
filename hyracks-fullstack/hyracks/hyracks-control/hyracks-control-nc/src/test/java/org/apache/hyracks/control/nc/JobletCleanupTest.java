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
package org.apache.hyracks.control.nc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.hyracks.api.application.INCServiceContext;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.ActivityId;
import org.apache.hyracks.api.dataflow.ConnectorDescriptorId;
import org.apache.hyracks.api.dataflow.OperatorDescriptorId;
import org.apache.hyracks.api.dataflow.TaskAttemptId;
import org.apache.hyracks.api.dataflow.TaskId;
import org.apache.hyracks.api.job.ActivityClusterGraph;
import org.apache.hyracks.api.job.IJobletEventListener;
import org.apache.hyracks.api.job.IJobletEventListenerFactory;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.api.job.JobKind;
import org.apache.hyracks.api.job.JobStatus;
import org.apache.hyracks.api.partitions.IPartition;
import org.apache.hyracks.api.partitions.PartitionId;
import org.apache.hyracks.api.resources.IDeallocatable;
import org.apache.hyracks.api.resources.memory.IFrameProfiler;
import org.apache.hyracks.api.resources.memory.IMemoryManager;
import org.apache.hyracks.api.result.IResultPartitionManager;
import org.apache.hyracks.comm.channels.NetworkOutputChannel;
import org.apache.hyracks.control.common.base.IClusterController;
import org.apache.hyracks.control.common.job.PartitionState;
import org.apache.hyracks.control.nc.partitions.PartitionManager;
import org.apache.hyracks.control.nc.work.CleanupJobletWork;
import org.apache.hyracks.net.protocols.muxdemux.AbstractChannelWriteInterface;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.InOrder;

/**
 * The CC completes a job only once every node has notified it of the joblet clean-up. A stopping node terminates its
 * executor before its work queue, so the clean-up of a job may run when the executor no longer accepts anything.
 */
public class JobletCleanupTest {

    private static final String NODE_ID = "nc1";
    private static final JobId JOB_ID = new JobId(1);

    private final Map<JobId, Joblet> jobletMap = new HashMap<>();
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    private NodeControllerService ncs;
    private INCServiceContext serviceCtx;
    private IClusterController cc;
    private IResultPartitionManager resultPartitionManager;
    private IJobletEventListener listener;
    private IDeallocatable resource;
    private PartitionManager partitionManager;
    private Joblet joblet;

    @Before
    public void setUp() {
        cc = mock(IClusterController.class);
        resultPartitionManager = mock(IResultPartitionManager.class);
        listener = mock(IJobletEventListener.class);
        resource = mock(IDeallocatable.class);
        serviceCtx = mock(INCServiceContext.class);
        when(serviceCtx.getFrameProfiler()).thenReturn(IFrameProfiler.NOOP_FRAME_PROFILER);

        ncs = mock(NodeControllerService.class);
        when(ncs.getId()).thenReturn(NODE_ID);
        when(ncs.getExecutor()).thenReturn(executor);
        when(ncs.getJobletMap()).thenReturn(jobletMap);
        when(ncs.getClusterController(any())).thenReturn(cc);
        when(ncs.getResultPartitionManager()).thenReturn(resultPartitionManager);
        partitionManager = new PartitionManager(ncs);
        when(ncs.getPartitionManager()).thenReturn(partitionManager);

        ActivityClusterGraph acg = mock(ActivityClusterGraph.class);
        when(acg.getFrameSize()).thenReturn(1024);
        IJobletEventListenerFactory listenerFactory = mock(IJobletEventListenerFactory.class);
        when(listenerFactory.createListener(any())).thenReturn(listener);
        joblet = new Joblet(ncs, null, JOB_ID, serviceCtx, acg, listenerFactory, 0, "UTC", JobKind.values()[0]);
        joblet.registerDeallocatable(resource);
        jobletMap.put(JOB_ID, joblet);
    }

    @After
    public void tearDown() {
        executor.shutdownNow();
    }

    @Test
    public void cleanupUsesTheExecutorWhileItAcceptsWork() throws Exception {
        Thread[] cleanupThread = new Thread[1];
        doAnswer(inv -> {
            cleanupThread[0] = Thread.currentThread();
            return null;
        }).when(resource).deallocate();
        cleanup(JobStatus.TERMINATED);
        terminateExecutor();
        Assert.assertNotNull(cleanupThread[0]);
        Assert.assertNotSame(Thread.currentThread(), cleanupThread[0]);
        verify(cc).notifyJobletCleanup(JOB_ID, NODE_ID);
    }

    @Test
    public void cleanupAfterExecutorTerminated() throws Exception {
        terminateExecutor();
        cleanup(JobStatus.FAILURE);
        InOrder order = inOrder(listener, resource, resultPartitionManager, cc);
        order.verify(listener).jobletFinish(JobStatus.FAILURE);
        order.verify(resource).deallocate();
        order.verify(resultPartitionManager).sweep(JOB_ID);
        order.verify(cc).notifyJobletCleanup(JOB_ID, NODE_ID);
        Assert.assertTrue(jobletMap.isEmpty());
    }

    @Test
    public void lastTaskEndsAfterExecutorTerminated() throws Exception {
        Task task = mock(Task.class);
        when(task.getTaskAttemptId()).thenReturn(taskAttemptId());
        joblet.addTask(task);
        cleanup(JobStatus.FAILURE);
        verify(cc, never()).notifyJobletCleanup(any(), any());
        terminateExecutor();
        joblet.removeTask(task);
        verify(resource).deallocate();
        verify(cc).notifyJobletCleanup(JOB_ID, NODE_ID);
    }

    @Test
    public void partitionsAndRequestsAreReleasedAfterExecutorTerminated() throws Exception {
        IPartition partition = registerPartition(0);
        NetworkOutputChannel request = mock(NetworkOutputChannel.class);
        doAnswer(inv -> {
            // it takes the lock of the channel, which the network thread holds when it calls the partition manager
            Assert.assertFalse(Thread.holdsLock(partitionManager));
            return null;
        }).when(request).abort(anyInt());
        partitionManager.registerPartitionRequest(partitionId(1), request);
        terminateExecutor();
        cleanup(JobStatus.FAILURE);
        verify(partition).deallocate();
        verify(request).abort(AbstractChannelWriteInterface.REMOTE_ERROR_CODE);
        verify(listener).jobletFinish(JobStatus.FAILURE);
        verify(cc).notifyJobletCleanup(JOB_ID, NODE_ID);
    }

    @Test
    public void failureToReleasePartitionsDoesNotPreventTheNotification() throws Exception {
        IPartition partition = registerPartition(0);
        doThrow(new IllegalStateException("expected")).when(partition).deallocate();
        terminateExecutor();
        cleanup(JobStatus.TERMINATED);
        verify(listener).jobletFinish(JobStatus.TERMINATED);
        verify(cc).notifyJobletCleanup(JOB_ID, NODE_ID);
    }

    @Test
    public void failureToReleaseMemoryDoesNotPreventTheNotification() throws Exception {
        IMemoryManager memoryManager = mock(IMemoryManager.class);
        when(memoryManager.allocate(anyLong())).thenReturn(true);
        IllegalStateException expected = new IllegalStateException("expected");
        doThrow(expected).when(memoryManager).deallocate(anyLong());
        when(serviceCtx.getMemoryManager()).thenReturn(memoryManager);
        joblet.allocateFrame(1024);
        assertCleanupFails(expected);
        verify(cc).notifyJobletCleanup(JOB_ID, NODE_ID);
    }

    @Test
    public void failureToFinishTheJobletIsNotReportedAsCleanedUp() throws Exception {
        // the listener commits the job's changes on this node
        IllegalStateException expected = new IllegalStateException("expected");
        doThrow(expected).when(listener).jobletFinish(any());
        assertCleanupFails(expected);
        verify(cc, never()).notifyJobletCleanup(any(), any());
    }

    private void cleanup(JobStatus status) {
        new CleanupJobletWork(ncs, JOB_ID, status).run();
    }

    private void assertCleanupFails(Exception expected) {
        try {
            cleanup(JobStatus.TERMINATED);
        } catch (Exception e) {
            Assert.assertSame(expected, e);
            return;
        }
        Assert.fail("clean-up should have failed");
    }

    private void terminateExecutor() throws InterruptedException {
        executor.shutdown();
        Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }

    private IPartition registerPartition(int senderIndex) throws Exception {
        IHyracksTaskContext taskCtx = mock(IHyracksTaskContext.class);
        when(taskCtx.getJobletContext()).thenReturn(joblet);
        IPartition partition = mock(IPartition.class);
        when(partition.getTaskContext()).thenReturn(taskCtx);
        partitionManager.registerPartition(partitionId(senderIndex), JOB_ID.getCcId(), taskAttemptId(), partition,
                PartitionState.COMMITTED, false);
        return partition;
    }

    private static PartitionId partitionId(int senderIndex) {
        return new PartitionId(JOB_ID, new ConnectorDescriptorId(0), senderIndex, 0);
    }

    private static TaskAttemptId taskAttemptId() {
        return new TaskAttemptId(new TaskId(new ActivityId(new OperatorDescriptorId(0), 0), 0), 0);
    }
}
