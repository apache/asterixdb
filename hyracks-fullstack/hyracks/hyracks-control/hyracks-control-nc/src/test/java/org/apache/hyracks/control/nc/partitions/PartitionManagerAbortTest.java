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
package org.apache.hyracks.control.nc.partitions;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import org.apache.hyracks.api.application.INCServiceContext;
import org.apache.hyracks.api.channels.IInputChannel;
import org.apache.hyracks.api.channels.IInputChannelMonitor;
import org.apache.hyracks.api.comm.NetworkAddress;
import org.apache.hyracks.api.context.IHyracksJobletContext;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.ActivityId;
import org.apache.hyracks.api.dataflow.ConnectorDescriptorId;
import org.apache.hyracks.api.dataflow.OperatorDescriptorId;
import org.apache.hyracks.api.dataflow.TaskAttemptId;
import org.apache.hyracks.api.dataflow.TaskId;
import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.ActivityClusterGraph;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.api.job.JobKind;
import org.apache.hyracks.api.job.JobStatus;
import org.apache.hyracks.api.partitions.PartitionId;
import org.apache.hyracks.api.resources.memory.IFrameProfiler;
import org.apache.hyracks.comm.channels.NetworkInputChannel;
import org.apache.hyracks.control.nc.Joblet;
import org.apache.hyracks.control.nc.NodeControllerService;
import org.apache.hyracks.control.nc.Task;
import org.apache.hyracks.control.nc.net.NetworkManager;
import org.apache.hyracks.ipc.sockets.PlainSocketChannelFactory;
import org.apache.hyracks.net.protocols.muxdemux.AbstractChannelWriteInterface;
import org.apache.hyracks.net.protocols.muxdemux.ChannelControlBlock;
import org.apache.hyracks.net.protocols.muxdemux.FullFrameChannelInterfaceFactory;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Runs a producing and a consuming node's network managers against each other, over loopback.
 */
public class PartitionManagerAbortTest {
    private static final int FRAME_SIZE = 1024;
    private static final int TIMEOUT_MS = 60_000;
    private static final JobId JOB = new JobId(1);
    private static final JobId NEXT_JOB = new JobId(2);

    private final ExecutorService executor = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "PartitionManagerAbortTest");
        t.setDaemon(true);
        return t;
    });
    // what the producing node hands to its executor, for each test to run when it chooses to
    private final BlockingQueue<Runnable> deferred = new LinkedBlockingQueue<>();
    private final List<ChannelControlBlock> consumerChannels = new CopyOnWriteArrayList<>();

    private PartitionManager producer;
    private InetSocketAddress producerAddress;
    private NetworkManager consumerNet;

    @Before
    public void setUp() throws Exception {
        ExecutorService deferring = mock(ExecutorService.class, inv -> {
            if ("execute".equals(inv.getMethod().getName())) {
                deferred.add(inv.getArgument(0));
            }
            return null;
        });
        NodeControllerService producerNcs = mock(NodeControllerService.class);
        when(producerNcs.getExecutor()).thenReturn(deferring);
        producer = new PartitionManager(producerNcs);
        NetworkManager producerNet = startNetwork(producer);
        NetworkAddress address = producerNet.getLocalNetworkAddress();
        producerAddress = new InetSocketAddress(address.getAddress(), address.getPort());
        consumerNet = startNetwork(new PartitionManager(mock(NodeControllerService.class)));
    }

    @After
    public void tearDown() {
        executor.shutdownNow();
    }

    @Test(timeout = TIMEOUT_MS)
    public void jobFailureReleasesAWriterWhoseConsumerIsGone() throws Exception {
        Consumer consumer = request(JOB);
        PipelinedPartition partition = partition(JOB);
        Thread[] writer = new Thread[1];
        Future<?> writing = executor.submit((Callable<Void>) () -> {
            writer[0] = Thread.currentThread();
            partition.open();
            // the consumer never returns a buffer
            while (true) {
                partition.nextFrame(frame());
            }
        });
        await(() -> writer[0] != null && writer[0].getName().contains(":SendingTo(")
                && writer[0].getState() == Thread.State.WAITING);

        producer.jobCompleted(JOB, JobStatus.FAILURE);
        deferred.take().run();

        HyracksDataException e = failureOf(writing);
        Assert.assertTrue(e.toString(), e.getMessage().contains("Connection has been aborted"));
        // as a task does having failed; neither may block or resurrect the channel
        partition.fail();
        partition.close();
        await(() -> consumer.errorCode == AbstractChannelWriteInterface.REMOTE_ERROR_CODE);
        await(() -> isClosed(consumerChannels.get(0)));
    }

    @Test(timeout = TIMEOUT_MS)
    public void lateAbortLeavesTheNextChannelInTheSlotAlone() throws Exception {
        Consumer consumer = request(JOB);
        PipelinedPartition partition = partition(JOB);
        partition.open();
        partition.nextFrame(frame());
        consumer.receive();
        // the job fails, but the task closes its channel before the abort gets to run
        producer.jobCompleted(JOB, JobStatus.FAILURE);
        partition.close();
        await(() -> consumer.eos && isClosed(consumerChannels.get(0)));

        Consumer nextConsumer = request(NEXT_JOB);
        PipelinedPartition nextPartition = partition(NEXT_JOB);
        nextPartition.open();
        Assert.assertEquals("slot was not reused", consumerChannels.get(0).getChannelId(),
                consumerChannels.get(1).getChannelId());

        deferred.take().run();

        for (int i = 0; i < 10; i++) {
            nextPartition.nextFrame(frame());
            nextConsumer.receive();
        }
        nextPartition.close();
        await(() -> nextConsumer.eos);
        Assert.assertEquals(AbstractChannelWriteInterface.NO_ERROR_CODE, nextConsumer.errorCode);
    }

    @Test(timeout = TIMEOUT_MS)
    public void closedChannelIsNotHeldUntilTheJobCompletes() throws Exception {
        Consumer consumer = request(JOB);
        PipelinedPartition partition = partition(JOB);
        partition.open();
        partition.close();
        await(() -> consumer.eos);
        producer.jobCompleted(JOB, JobStatus.FAILURE);
        Assert.assertTrue("nothing should be left to abort", deferred.isEmpty());
    }

    @Test(timeout = TIMEOUT_MS)
    public void successfulJobAbortsNothing() throws Exception {
        request(JOB);
        partition(JOB).open();
        producer.jobCompleted(JOB, JobStatus.TERMINATED);
        Assert.assertTrue(deferred.isEmpty());
    }

    @Test(timeout = TIMEOUT_MS)
    public void jobFailureReleasesAWriterStillWaitingForItsConsumer() throws Exception {
        PipelinedPartition partition = partition(JOB);
        Thread[] writer = new Thread[1];
        Future<?> opening = executor.submit((Callable<Void>) () -> {
            writer[0] = Thread.currentThread();
            partition.open();
            return null;
        });
        await(() -> writer[0] != null && writer[0].getState() == Thread.State.WAITING);
        producer.jobCompleted(JOB, JobStatus.FAILURE);
        deferred.take().run();
        Assert.assertTrue(failureOf(opening).matches(ErrorCode.TASK_ABORTED));
    }

    @Test(timeout = TIMEOUT_MS)
    public void openingAPartitionOfAFailedJobFails() {
        producer.jobCompleted(JOB, JobStatus.FAILURE);
        try {
            partition(JOB).open();
            Assert.fail("expected the open to fail");
        } catch (HyracksDataException e) {
            Assert.assertTrue(e.toString(), e.matches(ErrorCode.TASK_ABORTED));
        }
    }

    @Test(timeout = TIMEOUT_MS)
    public void openingAPartitionFailsWhileTheFailedJobStillHasTasks() {
        INCServiceContext serviceCtx = mock(INCServiceContext.class);
        when(serviceCtx.getFrameProfiler()).thenReturn(IFrameProfiler.NOOP_FRAME_PROFILER);
        Joblet joblet = new Joblet(mock(NodeControllerService.class), null, JOB, serviceCtx,
                mock(ActivityClusterGraph.class), null, 0, null, JobKind.USER_QUERY);
        TaskAttemptId taId = taskAttemptId();
        Task task = mock(Task.class);
        when(task.getTaskAttemptId()).thenReturn(taId);
        when(task.getJobletContext()).thenReturn(joblet);
        joblet.addTask(task);
        // the partition manager is not told of the failure, as if it had been long enough ago to be forgotten
        joblet.cleanup(JobStatus.FAILURE);
        try {
            new PipelinedPartition(task, producer, partitionId(JOB), taId).open();
            Assert.fail("expected the open to fail");
        } catch (HyracksDataException e) {
            Assert.assertTrue(e.toString(), e.matches(ErrorCode.TASK_ABORTED));
        }
    }

    private NetworkManager startNetwork(PartitionManager partitionManager) throws Exception {
        NetworkManager net = new NetworkManager("127.0.0.1", 0, partitionManager, 1, 1, null, 0,
                FullFrameChannelInterfaceFactory.INSTANCE, PlainSocketChannelFactory.INSTANCE, executor);
        net.start();
        return net;
    }

    private Consumer request(JobId jobId) throws HyracksDataException {
        NetworkInputChannel channel = new NetworkInputChannel(address -> {
            ChannelControlBlock ccb = consumerNet.connect(address);
            consumerChannels.add(ccb);
            return ccb;
        }, producerAddress, partitionId(jobId), 1);
        Consumer consumer = new Consumer(channel);
        channel.registerMonitor(consumer);
        channel.open(taskContext(jobId));
        return consumer;
    }

    private PipelinedPartition partition(JobId jobId) {
        return new PipelinedPartition(taskContext(jobId), producer, partitionId(jobId), taskAttemptId());
    }

    private static TaskAttemptId taskAttemptId() {
        return new TaskAttemptId(new TaskId(new ActivityId(new OperatorDescriptorId(0), 0), 0), 0);
    }

    private static PartitionId partitionId(JobId jobId) {
        return new PartitionId(jobId, new ConnectorDescriptorId(0), 0, 0);
    }

    private static IHyracksTaskContext taskContext(JobId jobId) {
        IHyracksJobletContext jobletCtx = mock(IHyracksJobletContext.class);
        when(jobletCtx.getJobId()).thenReturn(jobId);
        IHyracksTaskContext ctx = mock(IHyracksTaskContext.class);
        when(ctx.getJobletContext()).thenReturn(jobletCtx);
        when(ctx.getInitialFrameSize()).thenReturn(FRAME_SIZE);
        return ctx;
    }

    private static ByteBuffer frame() {
        return ByteBuffer.allocate(FRAME_SIZE);
    }

    private static boolean isClosed(ChannelControlBlock ccb) {
        return ccb.getState().get("completelyClosed").asBoolean();
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        // bounded by the timeout of the test
        while (!condition.getAsBoolean()) {
            TimeUnit.MILLISECONDS.sleep(5);
        }
    }

    private static HyracksDataException failureOf(Future<?> future) throws InterruptedException {
        try {
            future.get();
            throw new AssertionError("expected a failure");
        } catch (ExecutionException e) {
            return (HyracksDataException) e.getCause();
        }
    }

    private static class Consumer implements IInputChannelMonitor {
        private final NetworkInputChannel channel;
        private final BlockingQueue<Integer> available = new LinkedBlockingQueue<>();
        private volatile boolean eos;
        private volatile int errorCode = AbstractChannelWriteInterface.NO_ERROR_CODE;

        private Consumer(NetworkInputChannel channel) {
            this.channel = channel;
        }

        private void receive() throws InterruptedException {
            available.take();
            channel.recycleBuffer(channel.getNextBuffer());
        }

        @Override
        public void notifyFailure(IInputChannel channel, int errorCode) {
            this.errorCode = errorCode;
        }

        @Override
        public void notifyDataAvailability(IInputChannel channel, int nFrames) {
            available.add(nFrames);
        }

        @Override
        public void notifyEndOfStream(IInputChannel channel) {
            eos = true;
        }
    }
}
