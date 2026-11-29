/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hyracks.control.cc.job;

import static org.mockito.Matchers.any;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.HyracksException;
import org.apache.hyracks.api.job.JobFlag;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.api.job.JobSpecification;
import org.apache.hyracks.api.job.JobStatus;
import org.apache.hyracks.api.job.resource.IJobCapacityController;
import org.apache.hyracks.control.cc.ClusterControllerService;
import org.apache.hyracks.control.cc.NodeControllerState;
import org.apache.hyracks.control.cc.application.CCServiceContext;
import org.apache.hyracks.control.cc.cluster.INodeManager;
import org.apache.hyracks.control.cc.cluster.NodeManager;
import org.apache.hyracks.control.common.controllers.CCConfig;
import org.apache.hyracks.control.common.ipc.NodeControllerRemoteProxy;
import org.apache.hyracks.control.common.logs.LogFile;
import org.apache.hyracks.control.common.work.NoOpCallback;
import org.apache.hyracks.ipc.exceptions.IPCException;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.kohsuke.args4j.CmdLineException;
import org.mockito.Mockito;

public class JobManagerTest {

    private static final EnumSet<JobFlag> none = EnumSet.noneOf(JobFlag.class);

    private CCConfig ccConfig;

    @Before
    public void setup() throws IOException, CmdLineException {
        ccConfig = new CCConfig();
        ccConfig.getConfigManager().processConfig();
    }

    @Test
    public void test() throws IOException, CmdLineException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        IJobManager jobManager = spy(new JobManager(ccConfig, mockClusterControllerService(), jobCapacityController));

        // Submits runnable jobs.
        List<JobRun> acceptedRuns = new ArrayList<>();
        for (int id = 0; id < 4096; ++id) {
            // Mocks an immediately executable job.
            JobRun run = mockJobRun(id);
            JobSpecification job = mock(JobSpecification.class);
            when(run.getJobSpecification()).thenReturn(job);
            when(jobCapacityController.allocate(job, run.getJobId(), none))
                    .thenReturn(IJobCapacityController.JobSubmissionStatus.EXECUTE);

            // Submits the job.
            acceptedRuns.add(run);
            jobManager.add(run);
            Assert.assertTrue(jobManager.getRunningJobs().size() == id + 1);
            Assert.assertTrue(jobManager.getPendingJobs().isEmpty());
        }

        // Submits jobs that will be deferred due to the capacity limitation.
        List<JobRun> deferredRuns = new ArrayList<>();
        for (int id = 4096; id < 8192; ++id) {
            // Mocks a deferred job.
            JobRun run = mockJobRun(id);
            JobSpecification job = mock(JobSpecification.class);
            when(run.getJobSpecification()).thenReturn(job);
            when(jobCapacityController.allocate(job, run.getJobId(), none))
                    .thenReturn(IJobCapacityController.JobSubmissionStatus.QUEUE)
                    .thenReturn(IJobCapacityController.JobSubmissionStatus.EXECUTE);

            // Submits the job.
            deferredRuns.add(run);
            jobManager.add(run);
            Assert.assertTrue(jobManager.getRunningJobs().size() == 4096);
            Assert.assertTrue(jobManager.getPendingJobs().size() == id + 1 - 4096);
        }

        // Further jobs will be denied because the job queue is full.
        boolean jobQueueFull = false;
        try {
            JobRun run = mockJobRun(8193);
            JobSpecification job = mock(JobSpecification.class);
            when(run.getJobSpecification()).thenReturn(job);
            when(jobCapacityController.allocate(job, run.getJobId(), none))
                    .thenReturn(IJobCapacityController.JobSubmissionStatus.QUEUE)
                    .thenReturn(IJobCapacityController.JobSubmissionStatus.EXECUTE);
            jobManager.add(run);
        } catch (HyracksException e) {
            // Verifies the error code.
            jobQueueFull = e.matches(ErrorCode.JOB_QUEUE_FULL);
        }
        Assert.assertTrue(jobQueueFull);
        Assert.assertEquals(1, jobManager.getTotalRejectedJobs());

        // Completes runnable jobs.
        for (JobRun run : acceptedRuns) {
            jobManager.prepareComplete(run, JobStatus.TERMINATED, Collections.emptyList());
            jobManager.finalComplete(run);
        }
        Assert.assertTrue(jobManager.getRunningJobs().size() == 4096);
        Assert.assertTrue(jobManager.getPendingJobs().isEmpty());
        Assert.assertTrue(jobManager.getArchivedJobs().size() == ccConfig.getJobHistorySize());

        // Completes deferred jobs.
        for (JobRun run : deferredRuns) {
            jobManager.prepareComplete(run, JobStatus.TERMINATED, Collections.emptyList());
            jobManager.finalComplete(run);
        }
        Assert.assertTrue(jobManager.getRunningJobs().isEmpty());
        Assert.assertTrue(jobManager.getPendingJobs().isEmpty());
        Assert.assertTrue(jobManager.getArchivedJobs().size() == ccConfig.getJobHistorySize());
        verify(jobManager, times(8192)).prepareComplete(any(), any(), any());
        verify(jobManager, times(8192)).finalComplete(any());
    }

    @Test
    public void testExceedMax() throws HyracksException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        IJobManager jobManager = spy(new JobManager(ccConfig, mockClusterControllerService(), jobCapacityController));
        boolean rejected = false;
        // A job should be rejected immediately if its requirement exceeds the maximum capacity of the cluster.
        try {
            JobRun run = mockJobRun(1);
            JobSpecification job = mock(JobSpecification.class);
            when(run.getJobSpecification()).thenReturn(job);
            when(jobCapacityController.allocate(job, run.getJobId(), none))
                    .thenThrow(HyracksException.create(ErrorCode.JOB_REQUIREMENTS_EXCEED_CAPACITY, "1", "0"));
            jobManager.add(run);
        } catch (HyracksException e) {
            // Verifies the error code.
            rejected = e.matches(ErrorCode.JOB_REQUIREMENTS_EXCEED_CAPACITY);
        }
        Assert.assertTrue(rejected);
        Assert.assertTrue(jobManager.getRunningJobs().isEmpty());
        Assert.assertTrue(jobManager.getPendingJobs().isEmpty());
        Assert.assertTrue(jobManager.getArchivedJobs().size() == 0);
        Assert.assertEquals(1, jobManager.getTotalRejectedJobs());
    }

    @Test
    public void testRejectedCountIgnoresOtherFailures() throws HyracksException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        IJobManager jobManager = new JobManager(ccConfig, mockClusterControllerService(), jobCapacityController);
        JobRun run = mockJobRun(1);
        JobSpecification job = mock(JobSpecification.class);
        when(run.getJobSpecification()).thenReturn(job);
        JobId jobId = run.getJobId();
        when(jobCapacityController.allocate(job, jobId, none))
                .thenThrow(HyracksException.create(ErrorCode.JOB_REJECTED, jobId));
        try {
            jobManager.add(run);
            Assert.fail("expected the job to be rejected");
        } catch (HyracksException e) {
            Assert.assertTrue(e.matches(ErrorCode.JOB_REJECTED));
        }
        Assert.assertEquals(0, jobManager.getTotalRejectedJobs());
    }

    /** One report per job leaving admission, kept in order */
    private static final class Recorder implements IJobAdmissionListener {
        final List<JobSpecification> specs = new ArrayList<>();
        final List<Long> waits = new ArrayList<>();
        final List<Result> results = new ArrayList<>();

        @Override
        public void admissionEnded(JobSpecification spec, long waitNanos, Result result) {
            specs.add(spec);
            waits.add(waitNanos);
            results.add(result);
        }
    }

    private JobRun submit(IJobManager jobManager, IJobCapacityController jobCapacityController, long id,
            long createNanos, IJobCapacityController.JobSubmissionStatus first,
            IJobCapacityController.JobSubmissionStatus... then) throws HyracksException {
        JobRun run = mockJobRun(id);
        JobSpecification job = mock(JobSpecification.class);
        when(run.getJobSpecification()).thenReturn(job);
        when(run.getCreateNanoTime()).thenReturn(createNanos);
        when(jobCapacityController.allocate(job, run.getJobId(), none)).thenReturn(first, then);
        jobManager.add(run);
        return run;
    }

    @Test
    public void testAdmissionListener() throws HyracksException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        IJobManager jobManager = new JobManager(ccConfig, mockClusterControllerService(), jobCapacityController);
        Recorder recorder = new Recorder();
        jobManager.setAdmissionListener(recorder);

        // admitted straight away
        JobRun run1 = submit(jobManager, jobCapacityController, 1, System.nanoTime(),
                IJobCapacityController.JobSubmissionStatus.EXECUTE);
        // queued, then admitted once the first job releases its capacity
        JobRun run2 = submit(jobManager, jobCapacityController, 2, System.nanoTime() - 1_000_000_000L,
                IJobCapacityController.JobSubmissionStatus.QUEUE, IJobCapacityController.JobSubmissionStatus.EXECUTE);
        Assert.assertEquals(Collections.singletonList(run1.getJobSpecification()), recorder.specs);

        jobManager.prepareComplete(run1, JobStatus.TERMINATED, Collections.emptyList());
        jobManager.finalComplete(run1);
        Assert.assertEquals(List.of(run1.getJobSpecification(), run2.getJobSpecification()), recorder.specs);
        Assert.assertEquals(List.of(IJobAdmissionListener.Result.ADMITTED, IJobAdmissionListener.Result.ADMITTED),
                recorder.results);
        Assert.assertTrue(recorder.waits.get(0) >= 0 && recorder.waits.get(0) < 1_000_000_000L);
        Assert.assertTrue(recorder.waits.get(1) >= 1_000_000_000L);

        // an admitted job is reported once, not again as it runs, completes or is cancelled
        jobManager.cancel(run2.getJobId(), NoOpCallback.INSTANCE);
        jobManager.prepareComplete(run2, JobStatus.TERMINATED, Collections.emptyList());
        jobManager.finalComplete(run2);
        Assert.assertEquals(2, recorder.specs.size());

        // a listener that throws does not stop the job from running
        jobManager.setAdmissionListener((spec, waitNanos, result) -> {
            throw new IllegalStateException("listener failure");
        });
        submit(jobManager, jobCapacityController, 3, 0, IJobCapacityController.JobSubmissionStatus.EXECUTE);
        Assert.assertEquals(1, jobManager.getRunningJobsCount());

        // null removes the listener
        jobManager.setAdmissionListener(null);
        submit(jobManager, jobCapacityController, 4, 0, IJobCapacityController.JobSubmissionStatus.EXECUTE);
        Assert.assertEquals(2, recorder.specs.size());
    }

    @Test
    public void testAJobCancelledWhileQueuedIsReported() throws HyracksException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        IJobManager jobManager = new JobManager(ccConfig, mockClusterControllerService(), jobCapacityController);
        Recorder recorder = new Recorder();
        jobManager.setAdmissionListener(recorder);

        JobRun running = submit(jobManager, jobCapacityController, 1, System.nanoTime(),
                IJobCapacityController.JobSubmissionStatus.EXECUTE);
        JobRun queued = submit(jobManager, jobCapacityController, 2, System.nanoTime() - 2_000_000_000L,
                IJobCapacityController.JobSubmissionStatus.QUEUE, IJobCapacityController.JobSubmissionStatus.EXECUTE);
        Assert.assertEquals(1, jobManager.getPendingJobs().size());

        jobManager.cancel(queued.getJobId(), NoOpCallback.INSTANCE);
        Assert.assertTrue(jobManager.getPendingJobs().isEmpty());
        Assert.assertEquals(List.of(running.getJobSpecification(), queued.getJobSpecification()), recorder.specs);
        Assert.assertEquals(List.of(IJobAdmissionListener.Result.ADMITTED, IJobAdmissionListener.Result.CANCELLED),
                recorder.results);
        Assert.assertTrue(recorder.waits.get(1) >= 2_000_000_000L);

        // the cancelled job is gone from the queue, so releasing capacity neither admits nor reports it again
        jobManager.prepareComplete(running, JobStatus.TERMINATED, Collections.emptyList());
        jobManager.finalComplete(running);
        jobManager.cancel(queued.getJobId(), NoOpCallback.INSTANCE);
        Assert.assertEquals(2, recorder.specs.size());
    }

    @Test
    public void testAJobFailedWhileQueuedIsReported() throws HyracksException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        IJobManager jobManager = new JobManager(ccConfig, mockClusterControllerService(), jobCapacityController);
        Recorder recorder = new Recorder();
        jobManager.setAdmissionListener(recorder);

        JobRun running = submit(jobManager, jobCapacityController, 1, System.nanoTime(),
                IJobCapacityController.JobSubmissionStatus.EXECUTE);
        JobRun queued = mockJobRun(2);
        JobSpecification job = mock(JobSpecification.class);
        when(queued.getJobSpecification()).thenReturn(job);
        when(queued.getCreateNanoTime()).thenReturn(System.nanoTime());
        JobId queuedId = queued.getJobId();
        // the cluster shrinks while the job waits, so it can no longer ever be admitted
        when(jobCapacityController.allocate(job, queuedId, none))
                .thenReturn(IJobCapacityController.JobSubmissionStatus.QUEUE)
                .thenThrow(HyracksException.create(ErrorCode.JOB_REQUIREMENTS_EXCEED_CAPACITY, "1", "0"));
        jobManager.add(queued);

        jobManager.prepareComplete(running, JobStatus.TERMINATED, Collections.emptyList());
        jobManager.finalComplete(running);
        Assert.assertEquals(List.of(running.getJobSpecification(), job), recorder.specs);
        Assert.assertEquals(List.of(IJobAdmissionListener.Result.ADMITTED, IJobAdmissionListener.Result.REJECTED),
                recorder.results);
    }

    @Test
    public void testAJobRefusedAtSubmissionIsNotReported() throws HyracksException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        IJobManager jobManager = new JobManager(ccConfig, mockClusterControllerService(), jobCapacityController);
        Recorder recorder = new Recorder();
        jobManager.setAdmissionListener(recorder);
        JobRun run = mockJobRun(1);
        JobSpecification job = mock(JobSpecification.class);
        when(run.getJobSpecification()).thenReturn(job);
        JobId jobId = run.getJobId();
        when(jobCapacityController.allocate(job, jobId, none))
                .thenThrow(HyracksException.create(ErrorCode.JOB_REQUIREMENTS_EXCEED_CAPACITY, "1", "0"));
        try {
            jobManager.add(run);
            Assert.fail("expected the job to be refused");
        } catch (HyracksException e) {
            Assert.assertTrue(e.matches(ErrorCode.JOB_REQUIREMENTS_EXCEED_CAPACITY));
        }
        Assert.assertTrue(recorder.specs.isEmpty());
    }

    @Test
    public void testAdmitThenReject() throws HyracksException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        IJobManager jobManager = spy(new JobManager(ccConfig, mockClusterControllerService(), jobCapacityController));

        // A pending job should also be rejected if its requirement exceeds the updated maximum capacity of the cluster.
        // A normal run.
        JobRun run1 = mockJobRun(1);
        JobSpecification job1 = mock(JobSpecification.class);
        when(run1.getJobSpecification()).thenReturn(job1);
        when(jobCapacityController.allocate(job1, run1.getJobId(), none))
                .thenReturn(IJobCapacityController.JobSubmissionStatus.EXECUTE);
        jobManager.add(run1);

        // A failure run.
        JobRun run2 = mockJobRun(2);
        JobSpecification job2 = mock(JobSpecification.class);
        when(run2.getJobSpecification()).thenReturn(job2);
        when(jobCapacityController.allocate(job2, run2.getJobId(), none))
                .thenReturn(IJobCapacityController.JobSubmissionStatus.QUEUE)
                .thenThrow(HyracksException.create(ErrorCode.JOB_REQUIREMENTS_EXCEED_CAPACITY, "1", "0"));
        jobManager.add(run2);

        // Completes the first run.
        jobManager.prepareComplete(run1, JobStatus.TERMINATED, Collections.emptyList());
        jobManager.finalComplete(run1);

        // Verifies job status of the failed job.
        verify(run2, times(1)).setStatus(eq(JobStatus.PENDING), any());
        verify(run2, times(1)).setPendingStatus(eq(JobStatus.FAILURE), any());
    }

    @Test
    public void testNullJob() throws HyracksException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        IJobManager jobManager = new JobManager(ccConfig, mockClusterControllerService(), jobCapacityController);
        boolean invalidParameter = false;
        try {
            jobManager.add(null);
        } catch (HyracksException e) {
            invalidParameter = e.matches(ErrorCode.INVALID_INPUT_PARAMETER);
        }
        Assert.assertTrue(invalidParameter);
        Assert.assertTrue(jobManager.getRunningJobs().isEmpty());
        Assert.assertTrue(jobManager.getPendingJobs().isEmpty());
    }

    @Test
    public void testCancel() throws Exception {
        CCConfig ccConfig = new CCConfig();
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        IJobManager jobManager = spy(new JobManager(ccConfig, mockClusterControllerService(), jobCapacityController));

        // Submits runnable jobs.
        List<JobRun> acceptedRuns = new ArrayList<>();
        for (int id = 0; id < 4096; ++id) {
            // Mocks an immediately executable job.
            JobRun run = mockJobRun(id);
            JobSpecification job = mock(JobSpecification.class);
            when(run.getJobSpecification()).thenReturn(job);
            when(jobCapacityController.allocate(job, run.getJobId(), none))
                    .thenReturn(IJobCapacityController.JobSubmissionStatus.EXECUTE);

            // Submits the job.
            acceptedRuns.add(run);
            jobManager.add(run);
            Assert.assertTrue(jobManager.getRunningJobs().size() == id + 1);
            Assert.assertTrue(jobManager.getPendingJobs().isEmpty());
        }

        // Submits jobs that will be deferred due to the capacity limitation.
        List<JobRun> deferredRuns = new ArrayList<>();
        for (int id = 4096; id < 8192; ++id) {
            // Mocks a deferred job.
            JobRun run = mockJobRun(id);
            JobSpecification job = mock(JobSpecification.class);
            when(run.getJobSpecification()).thenReturn(job);
            when(jobCapacityController.allocate(job, run.getJobId(), none))
                    .thenReturn(IJobCapacityController.JobSubmissionStatus.QUEUE)
                    .thenReturn(IJobCapacityController.JobSubmissionStatus.EXECUTE);

            // Submits the job.
            deferredRuns.add(run);
            jobManager.add(run);
            Assert.assertTrue(jobManager.getRunningJobs().size() == 4096);
            Assert.assertTrue(jobManager.getPendingJobs().size() == id + 1 - 4096);
        }

        // Cancels deferred jobs.
        for (JobRun run : deferredRuns) {
            jobManager.cancel(run.getJobId(), NoOpCallback.INSTANCE);
        }

        // Cancels runnable jobs.
        for (JobRun run : acceptedRuns) {
            jobManager.cancel(run.getJobId(), NoOpCallback.INSTANCE);
        }

        Assert.assertTrue(jobManager.getPendingJobs().isEmpty());
        Assert.assertTrue(jobManager.getArchivedJobs().size() == ccConfig.getJobHistorySize());
        verify(jobManager, times(0)).prepareComplete(any(), any(), any());
        verify(jobManager, times(0)).finalComplete(any());
    }

    /**
     * A job whose submission fails after the listeners were told of its creation is never started, never
     * finished and never reported to the client, so nothing else can release what they registered for it. The
     * atomic statement protocol registers a global transaction there, and its repository is drained only by
     * the statement that holds the job id, so a stranded entry is retained for the lifetime of the CC.
     */
    @Test
    public void queueFullNotifiesCreationFailed() throws HyracksException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        ClusterControllerService ccs = mockClusterControllerService(0);
        IJobManager jobManager = new JobManager(ccConfig, ccs, jobCapacityController);

        JobRun run = mockJobRun(1);
        JobSpecification job = mock(JobSpecification.class);
        when(run.getJobSpecification()).thenReturn(job);
        when(jobCapacityController.allocate(job, run.getJobId(), none))
                .thenReturn(IJobCapacityController.JobSubmissionStatus.QUEUE);

        boolean jobQueueFull = false;
        try {
            jobManager.add(run);
        } catch (HyracksException e) {
            jobQueueFull = e.matches(ErrorCode.JOB_QUEUE_FULL);
        }

        Assert.assertTrue(jobQueueFull);
        verify(ccs.getContext()).notifyJobSubmissionFailed(run.getJobId(), job);
    }

    /**
     * The same, for a submission that fails unchecked. Queueing and execution can both throw a
     * RuntimeException, and an unknown submission status throws IllegalStateException, none of which the
     * HyracksDataException catch in {@code add} sees.
     */
    @Test
    public void uncheckedSubmissionFailureNotifiesCreationFailed() throws HyracksException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        ClusterControllerService ccs = mockClusterControllerService();
        IJobManager jobManager = new JobManager(ccConfig, ccs, jobCapacityController);

        JobRun run = mockJobRun(1);
        JobSpecification job = mock(JobSpecification.class);
        when(run.getJobSpecification()).thenReturn(job);
        when(jobCapacityController.allocate(job, run.getJobId(), none))
                .thenReturn(IJobCapacityController.JobSubmissionStatus.EXECUTE);
        doThrow(new IllegalStateException("cannot start")).when(run).setStatus(eq(JobStatus.RUNNING), any());

        boolean failed = false;
        try {
            jobManager.add(run);
        } catch (IllegalStateException e) {
            failed = true;
        }

        Assert.assertTrue(failed);
        verify(ccs.getContext()).notifyJobSubmissionFailed(run.getJobId(), job);
    }

    /**
     * The negative control: a job that is accepted is released by its completion, so notifying a failed
     * creation for it would deregister a transaction the statement is still going to commit.
     */
    @Test
    public void acceptedSubmissionDoesNotNotifyCreationFailed() throws HyracksException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        ClusterControllerService ccs = mockClusterControllerService();
        IJobManager jobManager = new JobManager(ccConfig, ccs, jobCapacityController);

        JobRun run = mockJobRun(1);
        JobSpecification job = mock(JobSpecification.class);
        when(run.getJobSpecification()).thenReturn(job);
        when(jobCapacityController.allocate(job, run.getJobId(), none))
                .thenReturn(IJobCapacityController.JobSubmissionStatus.EXECUTE);

        jobManager.add(run);

        verify(ccs.getContext(), never()).notifyJobSubmissionFailed(any(), any());
    }

    /**
     * A node that has gone away stays registered until its heartbeats lapse, so cleaning up a job on it fails
     * with a bare IPC failure. Uncoded, that reaches the client as an internal error rather than as the node
     * being unreachable.
     */
    @Test
    public void unreachableNodeFailsCleanupAsNodeUnreachable() throws Exception {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        ClusterControllerService ccs = mockClusterControllerService();
        IJobManager jobManager = new JobManager(ccConfig, ccs, jobCapacityController);
        NodeControllerRemoteProxy nodeController =
                ccs.getNodeManager().getNodeControllerState("node1").getNodeController();
        doThrow(new IPCException(new IOException("Connection failed"))).when(nodeController).cleanUpJoblet(any(),
                any());

        JobRun run = mockJobRun(1);
        try {
            jobManager.prepareComplete(run, JobStatus.FAILURE, Collections.emptyList());
            Assert.fail("cleanup on an unreachable node should fail");
        } catch (HyracksException e) {
            Assert.assertTrue(String.valueOf(e), e.matches(ErrorCode.NODE_UNREACHABLE));
        }
    }

    @Test
    public void testHistorySizeChangeAppliesOnTheNextJob() throws HyracksException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        IJobManager jobManager = new JobManager(ccConfig, mockClusterControllerService(), jobCapacityController);
        int historySize = ccConfig.getJobHistorySize();
        for (int id = 0; id <= historySize; ++id) {
            runToCompletion(jobManager, jobCapacityController, id);
        }
        Assert.assertEquals(historySize, jobManager.getArchivedJobs().size());

        // a smaller history drops every surplus entry on the next archived job, not one per job
        ccConfig.setJobHistorySize(2);
        runToCompletion(jobManager, jobCapacityController, historySize + 1);
        Assert.assertEquals(2, jobManager.getArchivedJobs().size());
    }

    @Test
    public void testQueueCapacityChangeAppliesOnTheNextJob() throws HyracksException {
        IJobCapacityController jobCapacityController = mock(IJobCapacityController.class);
        IJobManager jobManager = new JobManager(ccConfig, mockClusterControllerService(), jobCapacityController);
        for (int id = 0; id < 2; ++id) {
            JobRun run = mockJobRun(id);
            JobSpecification job = mock(JobSpecification.class);
            when(run.getJobSpecification()).thenReturn(job);
            when(jobCapacityController.allocate(job, run.getJobId(), none))
                    .thenReturn(IJobCapacityController.JobSubmissionStatus.QUEUE);
            jobManager.add(run);
        }
        Assert.assertEquals(2, jobManager.getPendingJobs().size());

        ccConfig.getConfigManager().set(CCConfig.Option.JOB_QUEUE_CAPACITY, 2);
        JobRun run = mockJobRun(2);
        JobSpecification job = mock(JobSpecification.class);
        when(run.getJobSpecification()).thenReturn(job);
        when(jobCapacityController.allocate(job, run.getJobId(), none))
                .thenReturn(IJobCapacityController.JobSubmissionStatus.QUEUE);
        try {
            jobManager.add(run);
            Assert.fail("the queue should be full at its new capacity");
        } catch (HyracksException e) {
            Assert.assertTrue(String.valueOf(e), e.matches(ErrorCode.JOB_QUEUE_FULL));
        }
    }

    private void runToCompletion(IJobManager jobManager, IJobCapacityController jobCapacityController, long id)
            throws HyracksException {
        JobRun run = mockJobRun(id);
        JobSpecification job = mock(JobSpecification.class);
        when(run.getJobSpecification()).thenReturn(job);
        when(jobCapacityController.allocate(job, run.getJobId(), none))
                .thenReturn(IJobCapacityController.JobSubmissionStatus.EXECUTE);
        jobManager.add(run);
        jobManager.prepareComplete(run, JobStatus.TERMINATED, Collections.emptyList());
        jobManager.finalComplete(run);
    }

    private JobRun mockJobRun(long id) {
        JobRun run = mock(JobRun.class, Mockito.RETURNS_DEEP_STUBS);
        when(run.getExceptions()).thenReturn(Collections.emptyList());
        when(run.getActivityClusterGraph().isReportTaskDetails()).thenReturn(true);
        when(run.getPendingExceptions()).thenReturn(Collections.emptyList());
        JobId jobId = new JobId(id);
        when(run.getJobId()).thenReturn(jobId);

        Set<String> nodes = new HashSet<>();
        nodes.add("node1");
        nodes.add("node2");
        when(run.getParticipatingNodeIds()).thenReturn(nodes);
        when(run.getCleanupPendingNodeIds()).thenReturn(nodes);
        return run;
    }

    /** @param jobQueueCapacity the capacity the job queue reads, rather than the configured one */
    private ClusterControllerService mockClusterControllerService(int jobQueueCapacity) {
        ClusterControllerService ccs = mockClusterControllerService();
        CCConfig queueConfig = mock(CCConfig.class);
        when(queueConfig.getJobQueueCapacity()).thenReturn(jobQueueCapacity);
        when(ccs.getCCConfig()).thenReturn(queueConfig);
        return ccs;
    }

    private ClusterControllerService mockClusterControllerService() {
        ClusterControllerService ccs = mock(ClusterControllerService.class);
        CCServiceContext ccServiceCtx = mock(CCServiceContext.class);
        LogFile logFile = mock(LogFile.class);
        INodeManager nodeManager = mockNodeManager();
        when(ccs.getContext()).thenReturn(ccServiceCtx);
        when(ccs.getJobLogFile()).thenReturn(logFile);
        when(ccs.getNodeManager()).thenReturn(nodeManager);
        when(ccs.getCCConfig()).thenReturn(ccConfig);
        return ccs;
    }

    private INodeManager mockNodeManager() {
        INodeManager nodeManager = mock(NodeManager.class);
        NodeControllerState ncState = mock(NodeControllerState.class);
        NodeControllerRemoteProxy nodeController = mock(NodeControllerRemoteProxy.class);
        when(nodeManager.getNodeControllerState(any())).thenReturn(ncState);
        when(ncState.getNodeController()).thenReturn(nodeController);
        return nodeManager;
    }

}
