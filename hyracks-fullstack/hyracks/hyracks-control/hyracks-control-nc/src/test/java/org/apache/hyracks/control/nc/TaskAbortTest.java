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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.hyracks.api.comm.IFrame;
import org.apache.hyracks.api.comm.IFrameReader;
import org.apache.hyracks.api.comm.IFrameWriter;
import org.apache.hyracks.api.comm.IPartitionCollector;
import org.apache.hyracks.api.comm.PartitionChannel;
import org.apache.hyracks.api.comm.VSizeFrame;
import org.apache.hyracks.api.context.IHyracksFrameMgrContext;
import org.apache.hyracks.api.dataflow.ActivityId;
import org.apache.hyracks.api.dataflow.IOperatorNodePushable;
import org.apache.hyracks.api.dataflow.OperatorDescriptorId;
import org.apache.hyracks.api.dataflow.TaskAttemptId;
import org.apache.hyracks.api.dataflow.TaskId;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobFlag;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.api.util.InvokeUtil;
import org.apache.hyracks.control.common.work.AbstractWork;
import org.apache.hyracks.control.common.work.WorkQueue;
import org.apache.hyracks.control.nc.work.NotifyTaskCompleteWork;
import org.apache.hyracks.control.nc.work.NotifyTaskFailureWork;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

/**
 * An operator may only emit its output on {@link IFrameWriter#close()}, so an abort which arrives before the close must
 * fail the operator first: closing it with the interrupt cleared, and not failed, does all of that work for a job which
 * no longer exists, and nothing interrupts the task a second time.
 */
public class TaskAbortTest {

    private static final int FRAME_SIZE = 1024;

    private final List<String> events = new ArrayList<>();
    private WorkQueue workQueue;
    private IFrameReader reader;
    private IPartitionCollector collector;
    private BufferingWriter writer;
    private Task task;

    @Before
    public void setUp() throws Exception {
        IHyracksFrameMgrContext frameCtx = mock(IHyracksFrameMgrContext.class);
        when(frameCtx.getInitialFrameSize()).thenReturn(FRAME_SIZE);
        when(frameCtx.allocateFrame(anyInt())).thenAnswer(inv -> ByteBuffer.allocate(inv.getArgument(0)));
        Joblet joblet = mock(Joblet.class);
        when(joblet.getJobId()).thenReturn(new JobId(1));
        when(joblet.allocateVSizeFrame()).thenAnswer(inv -> new VSizeFrame(frameCtx));
        workQueue = mock(WorkQueue.class);
        NodeControllerService ncs = mock(NodeControllerService.class);
        when(ncs.getId()).thenReturn("nc1");
        when(ncs.getWorkQueue()).thenReturn(workQueue);

        reader = mock(IFrameReader.class);
        doAnswer(inv -> {
            event("reader.close");
            return null;
        }).when(reader).close();
        collector = mock(IPartitionCollector.class);
        when(collector.getReader()).thenReturn(reader);
        writer = new BufferingWriter();
        IOperatorNodePushable operator = mock(IOperatorNodePushable.class);
        when(operator.getInputFrameWriter(0)).thenReturn(writer);

        TaskAttemptId taskId = new TaskAttemptId(new TaskId(new ActivityId(new OperatorDescriptorId(0), 0), 0), 0);
        task = new Task(joblet, EnumSet.noneOf(JobFlag.class), taskId, 1, "test", mock(ExecutorService.class), ncs,
                Collections.singletonList(Collections.singletonList(mock(PartitionChannel.class))));
        task.setTaskRuntime(new IPartitionCollector[] { collector }, operator);
    }

    @After
    public void tearDown() {
        Thread.interrupted();
    }

    @Test
    public void outputIsEmittedWhenNotAborted() throws Exception {
        when(reader.nextFrame(any(IFrame.class))).thenReturn(true, true, false);
        task.run();
        assertEvents("open", "nextFrame", "nextFrame", "close", "output", "reader.close");
        assertNotified(NotifyTaskCompleteWork.class);
    }

    @Test
    public void abortBetweenFramesFailsTheWriter() throws Exception {
        when(reader.nextFrame(any(IFrame.class))).thenReturn(true).thenAnswer(inv -> {
            task.abort();
            return true;
        });
        task.run();
        // the frame read after the abort is not processed, nor are those before it output
        assertEvents("open", "nextFrame", "fail", "close", "reader.close");
        assertNotified(NotifyTaskFailureWork.class);
    }

    @Test
    public void abortOnTheLastFrameFailsTheWriter() throws Exception {
        when(reader.nextFrame(any(IFrame.class))).thenReturn(true, false);
        // an operator which neither blocks nor writes a frame does not observe the interrupt
        writer.onNextFrame = task::abort;
        task.run();
        assertEvents("open", "nextFrame", "fail", "close", "reader.close");
        assertNotified(NotifyTaskFailureWork.class);
    }

    @Test
    public void abortWhoseInterruptWasLostStillFailsTheWriter() throws Exception {
        when(reader.nextFrame(any(IFrame.class))).thenReturn(true, false);
        writer.onNextFrame = () -> {
            task.abort();
            Thread.interrupted();
        };
        task.run();
        assertEvents("open", "nextFrame", "fail", "close", "reader.close");
        assertNotified(NotifyTaskFailureWork.class);
    }

    @Test
    public void abortStillInProgressDoesNotInterruptTheCleanup() throws Exception {
        Thread taskThread = Thread.currentThread();
        CountDownLatch flagSet = new CountDownLatch(1);
        CountDownLatch failing = new CountDownLatch(1);
        // called by abort() after it has set its flag, and before it interrupts the task: hold it there until the task
        // either waits for it, or goes ahead and fails the writer
        doAnswer(inv -> {
            flagSet.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (taskThread.getState() != Thread.State.BLOCKED && !failing.await(1, TimeUnit.MILLISECONDS)
                    && System.nanoTime() < deadline) {
                // keep waiting
            }
            return null;
        }).when(collector).abort();
        Thread aborter = new Thread(task::abort);
        when(reader.nextFrame(any(IFrame.class))).thenReturn(true).thenAnswer(inv -> {
            aborter.start();
            flagSet.await();
            return true;
        });
        writer.onFail = () -> {
            failing.countDown();
            // the abort's interrupt has been delivered by the time this returns
            InvokeUtil.doUninterruptibly(aborter::join);
        };
        task.run();
        assertEvents("open", "nextFrame", "fail", "close", "reader.close");
        assertNotified(NotifyTaskFailureWork.class);
    }

    @Test
    public void abortDuringCloseIsSeenByTheWriter() throws Exception {
        when(reader.nextFrame(any(IFrame.class))).thenReturn(true, false);
        writer.onClose = task::abort;
        task.run();
        assertEvents("open", "nextFrame", "close", "reader.close");
        assertNotified(NotifyTaskFailureWork.class);
    }

    @Test
    public void abortDuringCloseIsNotReportedAsCompletion() throws Exception {
        when(reader.nextFrame(any(IFrame.class))).thenReturn(true, false);
        writer.onOutput = task::abort;
        task.run();
        assertEvents("open", "nextFrame", "close", "output", "reader.close");
        assertNotified(NotifyTaskFailureWork.class);
    }

    /**
     * Records the event, and whether it ran interrupted: an assertion here would be caught, and dropped, by the task
     */
    private void event(String name) {
        events.add(Thread.currentThread().isInterrupted() ? name + " (interrupted)" : name);
    }

    private void assertEvents(String... expected) {
        Assert.assertEquals(Arrays.asList(expected), events);
    }

    private void assertNotified(Class<? extends AbstractWork> expected) {
        ArgumentCaptor<AbstractWork> work = ArgumentCaptor.forClass(AbstractWork.class);
        verify(workQueue).schedule(work.capture());
        Assert.assertEquals(expected, work.getValue().getClass());
    }

    /**
     * Holds its output back until it is closed, as an aggregate or a sort does
     */
    private class BufferingWriter implements IFrameWriter {
        private Runnable onNextFrame = () -> {
        };
        private Runnable onFail = () -> {
        };
        private Runnable onClose = () -> {
        };
        private Runnable onOutput = () -> {
        };
        private boolean failed;

        @Override
        public void open() {
            event("open");
        }

        @Override
        public void nextFrame(ByteBuffer buffer) {
            event("nextFrame");
            onNextFrame.run();
        }

        @Override
        public void fail() {
            onFail.run();
            event("fail");
            failed = true;
        }

        @Override
        public void close() throws HyracksDataException {
            event("close");
            onClose.run();
            if (failed) {
                return;
            }
            InvokeUtil.failIfInterrupted();
            event("output");
            onOutput.run();
        }
    }
}
