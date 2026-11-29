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

import java.io.Serializable;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.time.ZoneId;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.HyracksException;
import org.apache.hyracks.api.exceptions.IFormattedException;
import org.apache.hyracks.api.job.ActivityClusterGraph;
import org.apache.hyracks.api.job.HyracksJobProperty;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.api.job.JobKind;
import org.apache.hyracks.api.job.JobSpecification;
import org.apache.hyracks.api.job.JobStatus;
import org.apache.hyracks.api.job.resource.IClusterCapacity;
import org.apache.hyracks.api.job.resource.IJobCapacityController;
import org.apache.hyracks.api.job.resource.IReadOnlyClusterCapacity;
import org.apache.hyracks.api.util.ExceptionUtils;
import org.apache.hyracks.control.cc.ClusterControllerService;
import org.apache.hyracks.control.cc.NodeControllerState;
import org.apache.hyracks.control.cc.application.CCServiceContext;
import org.apache.hyracks.control.cc.cluster.INodeManager;
import org.apache.hyracks.control.cc.scheduler.FIFOJobQueue;
import org.apache.hyracks.control.cc.scheduler.IJobQueue;
import org.apache.hyracks.control.common.controllers.CCConfig;
import org.apache.hyracks.control.common.work.IResultCallback;
import org.apache.hyracks.control.common.work.NoOpCallback;
import org.apache.hyracks.ipc.exceptions.IPCException;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

// Job manager manages all jobs that haven been submitted to the cluster.
public class JobManager implements IJobManager {

    private static final Logger LOGGER = LogManager.getLogger();

    private final ClusterControllerService ccs;
    private final Map<JobId, JobRun> activeRunMap;
    private final Map<JobId, JobRun> runMapArchive;
    private final Map<JobId, List<Exception>> runMapHistory;
    private final IJobCapacityController jobCapacityController;
    private final AtomicLong successfulJobs;
    private final AtomicLong totalFailedJobs;
    private final AtomicLong totalCancelledJobs;
    private final AtomicLong totalRejectedJobs;
    private long queryJobs;
    private long sysQueryJobs;
    private long ddlJobs;
    private long dmlJobs;
    private long ingestionJobs;
    private IJobQueue jobQueue;
    private volatile IJobAdmissionListener admissionListener = IJobAdmissionListener.NO_OP;

    public JobManager(CCConfig ccConfig, ClusterControllerService ccs, IJobCapacityController jobCapacityController) {
        this.ccs = ccs;
        this.jobCapacityController = jobCapacityController;
        this.successfulJobs = new AtomicLong();
        this.totalFailedJobs = new AtomicLong();
        this.totalCancelledJobs = new AtomicLong();
        this.totalRejectedJobs = new AtomicLong();
        try {
            Constructor<?> jobQueueConstructor = this.getClass().getClassLoader().loadClass(ccConfig.getJobQueueClass())
                    .getConstructor(IJobManager.class, IJobCapacityController.class);
            jobQueue = (IJobQueue) jobQueueConstructor.newInstance(this, this.jobCapacityController);
        } catch (ClassNotFoundException | InstantiationException | IllegalAccessException | NoSuchMethodException
                | InvocationTargetException e) {
            if (LOGGER.isWarnEnabled()) {
                LOGGER.log(Level.WARN, "class " + ccConfig.getJobQueueClass() + " could not be used: ", e);
            }
            // Falls back to the default implementation if the user-provided class name is not valid.
            jobQueue = new FIFOJobQueue(this, jobCapacityController);
        }
        activeRunMap = new HashMap<>();
        runMapArchive = new LinkedHashMap<>() {
            private static final long serialVersionUID = -1406441385508773629L;

            @Override
            protected boolean removeEldestEntry(Map.Entry<JobId, JobRun> eldest) {
                return trimToSize(this, ccConfig.getJobHistorySize());
            }
        };
        runMapHistory = new LinkedHashMap<>() {
            private static final long serialVersionUID = 7572062687032652986L;

            @Override
            protected boolean removeEldestEntry(Map.Entry<JobId, List<Exception>> eldest) {
                // history size + 1 is for the case when history size = 0
                return trimToSize(this, 100 * (ccConfig.getJobHistorySize() + 1));
            }
        };
    }

    /**
     * Removes the eldest entries of {@code map} until it holds at most {@code maxSize}. The limit is read on every
     * insert, so a smaller limit can leave the map several entries over; trimming them all at once makes a shrink
     * take effect on the next insert rather than one entry per insert.
     *
     * @return always {@code false}, as {@link LinkedHashMap#removeEldestEntry} requires of an implementation that
     *         modifies the map itself
     */
    private static boolean trimToSize(LinkedHashMap<?, ?> map, int maxSize) {
        Iterator<?> it = map.keySet().iterator();
        while (map.size() > maxSize && it.hasNext()) {
            it.next();
            it.remove();
        }
        return false;
    }

    @Override
    public void add(JobRun jobRun) throws HyracksException {
        checkJob(jobRun);
        JobSpecification job = jobRun.getJobSpecification();
        CCServiceContext serviceCtx = ccs.getContext();
        boolean creationNotified = false;
        boolean submitted = false;
        try {
            IJobCapacityController.JobSubmissionStatus status =
                    jobCapacityController.allocate(job, jobRun.getJobId(), jobRun.getFlags());
            // set before the notification, not after: it fans out to several listeners, and one that throws
            // partway leaves the listeners ahead of it holding state only this failure path will release
            creationNotified = true;
            serviceCtx.notifyJobCreation(jobRun.getJobId(), job, status);
            switch (status) {
                case QUEUE:
                    queueJob(jobRun);
                    break;
                case EXECUTE:
                    executeJob(jobRun);
                    break;
                default:
                    throw new IllegalStateException("unknown submission status: " + status);
            }
            submitted = true;
        } catch (HyracksException ex) {
            // JOB_QUEUE_FULL and JOB_REQUIREMENTS_EXCEED_CAPACITY are thrown as HyracksException, not as
            // HyracksDataException, so catching only the latter left them out of the rejected count
            handleException(ex);
            throw ex;
        } finally {
            if (creationNotified && !submitted) {
                // the job will neither start nor finish, so no later notification releases what the creation
                // notification registered, and the client never receives the job id to release it either.
                serviceCtx.notifyJobSubmissionFailed(jobRun.getJobId(), job);
            }
        }
    }

    @Override
    public void cancel(JobId jobId, IResultCallback<Void> callback) throws HyracksException {
        // Cancels a running job.
        if (activeRunMap.containsKey(jobId)) {
            JobRun jobRun = activeRunMap.get(jobId);
            // The following call will abort all ongoing tasks and then consequently
            // trigger JobCleanupWork and JobCleanupNotificationWork which will update the lifecycle of the job.
            // Therefore, we do not remove the job out of activeRunMap here.
            jobRun.getExecutor().cancelJob(callback);
            return;
        }
        // Removes a pending job.
        JobRun jobRun = jobQueue.remove(jobId);
        if (jobRun != null) {
            notifyAdmissionEnded(jobRun, IJobAdmissionListener.Result.CANCELLED);
            incrementCancelledJobs();
            List<Exception> exceptions =
                    Collections.singletonList(HyracksException.create(ErrorCode.JOB_CANCELED, jobId));
            // Since the job has not been executed, we only need to update its status and lifecycle here.
            jobRun.setStatus(JobStatus.FAILURE_BEFORE_EXECUTION, exceptions);
            runMapArchive.put(jobId, jobRun);
            runMapHistory.put(jobId, exceptions);
            CCServiceContext serviceCtx = ccs.getContext();
            if (serviceCtx != null) {
                try {
                    serviceCtx.notifyJobFinish(jobId, jobRun.getJobSpecification(), JobStatus.FAILURE_BEFORE_EXECUTION,
                            exceptions);
                } catch (Exception e) {
                    LOGGER.error("Exception notifying cancel on pending job {}", jobId, e);
                    throw HyracksDataException.create(e);
                }
            }
        }
        callback.setValue(null);
    }

    @Override
    public void prepareComplete(JobRun run, JobStatus status, List<Exception> exceptions) throws HyracksException {
        checkJob(run);
        ccs.removeJobParameterByteStore(run.getJobId());
        if (status == JobStatus.FAILURE_BEFORE_EXECUTION) {
            // only the job queue fails a job this way, as it drops a queued job it can no longer admit
            notifyAdmissionEnded(run, IJobAdmissionListener.Result.REJECTED);
            run.setPendingStatus(JobStatus.FAILURE, exceptions);
            finalComplete(run);
            return;
        }
        if (run.getPendingStatus() != null && run.getCleanupPendingNodeIds().isEmpty()) {
            finalComplete(run);
            return;
        }
        if (run.getPendingStatus() != null) {
            return;
        }
        Set<String> targetNodes = run.getParticipatingNodeIds();
        run.getCleanupPendingNodeIds().addAll(targetNodes);
        if (run.getPendingStatus() != JobStatus.FAILURE && run.getPendingStatus() != JobStatus.TERMINATED) {
            run.setPendingStatus(status, exceptions);
        }

        if (!targetNodes.isEmpty()) {
            cleanupJobOnNodes(run, status, targetNodes);
        } else {
            finalComplete(run);
        }

    }

    private void cleanupJobOnNodes(JobRun run, JobStatus status, Set<String> targetNodes) throws HyracksException {
        Throwable caughtException = null;
        JobId jobId = run.getJobId();
        INodeManager nodeManager = ccs.getNodeManager();
        Set<String> toDelete = new HashSet<>();
        for (String n : targetNodes) {
            NodeControllerState ncs = nodeManager.getNodeControllerState(n);
            if (ncs == null) {
                toDelete.add(n);
            } else {
                try {
                    ncs.getNodeController().cleanUpJoblet(jobId, status);
                } catch (IPCException e) {
                    LOGGER.error("Exception cleaning up joblet {} on node {}", jobId, n, e);
                    caughtException = ExceptionUtils.suppress(caughtException,
                            HyracksException.create(ErrorCode.NODE_UNREACHABLE, e, n));
                } catch (Exception e) {
                    LOGGER.error("Exception cleaning up joblet {} on node {}", jobId, n, e);
                    caughtException = ExceptionUtils.suppress(caughtException, e);
                }
            }
        }
        targetNodes.removeAll(toDelete);
        run.getCleanupPendingNodeIds().removeAll(toDelete);
        if (run.getCleanupPendingNodeIds().isEmpty()) {
            finalComplete(run);
        }
        // throws caught exceptions if any
        if (caughtException != null) {
            throw HyracksException.wrapOrThrowUnchecked(caughtException);
        }
    }

    @Override
    public void finalComplete(JobRun run) throws HyracksException {
        checkJob(run);
        boolean successful = run.getPendingStatus() == JobStatus.TERMINATED;

        JobId jobId = run.getJobId();
        Throwable caughtException = null;
        CCServiceContext serviceCtx = ccs.getContext();
        JobSpecification spec = run.getJobSpecification();
        try {
            serviceCtx.notifyJobFinish(jobId, spec, run.getPendingStatus(), run.getPendingExceptions());
        } catch (Exception e) {
            LOGGER.error("Exception notifying job finish {}", jobId, e);
            caughtException = e;
        }
        run.setStatus(run.getPendingStatus(), run.getPendingExceptions());
        run.setEndTime(System.currentTimeMillis());
        if (activeRunMap.remove(jobId) != null) {
            updateActiveJobCounts(spec, -1);
            incrementJobCounters(run, successful);

            // non-active jobs have zero capacity
            releaseJobCapacity(run);
        }
        runMapArchive.put(jobId, run);
        runMapHistory.put(jobId, run.getExceptions());

        if (run.getActivityClusterGraph().isReportTaskDetails()) {
            try {
                ccs.getJobLogFile().log(createJobLogObject(run));
            } catch (Exception e) {
                LOGGER.error("Exception reporting task details for job {}", jobId, e);
                caughtException = ExceptionUtils.suppress(caughtException, e);
            }
        }

        // Picks the next job to execute.
        pickJobsToRun();

        // throws caught exceptions if any
        if (caughtException != null) {
            throw HyracksException.wrapOrThrowUnchecked(caughtException);
        }
    }

    private void updateActiveJobCounts(JobSpecification spec, int delta) {
        Serializable property = spec.getProperty(HyracksJobProperty.JOB_KIND);
        if (property instanceof JobKind) {
            switch ((JobKind) property) {
                case USER_QUERY:
                    queryJobs += delta;
                    break;
                case SYS_QUERY:
                    sysQueryJobs += delta;
                    break;
                case DDL:
                    ddlJobs += delta;
                    break;
                case DML:
                    dmlJobs += delta;
                    break;
                case INGESTION:
                    ingestionJobs += delta;
                    break;
                default:
                    break;
            }
        }
    }

    /**
     * Increments the job counters depending on the status
     *
     * @param run job run
     * @param successful if job is successful
     */
    private void incrementJobCounters(JobRun run, boolean successful) {
        if (successful) {
            incrementSuccessfulJobs();
            return;
        }

        if (run.getExceptions() != null && !run.getExceptions().isEmpty() && isCancelledJob(run)) {
            incrementCancelledJobs();
        } else {
            incrementFailedJobs();
        }
    }

    /**
     * Checks the exceptions for a job run to see if the job is cancelled
     *
     * @param run job run
     * @return true if cancelled job, false otherwise
     */
    private boolean isCancelledJob(JobRun run) {
        List<Exception> exceptions = run.getExceptions();
        for (Exception e : exceptions) {
            if (e instanceof IFormattedException f && f.getErrorCode() == ErrorCode.JOB_CANCELED.intValue()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public Collection<JobRun> getRunningJobs() {
        return activeRunMap.values();
    }

    @Override
    public int getRunningJobsCount() {
        return activeRunMap.size();
    }

    @Override
    public Collection<JobRun> getPendingJobs() {
        return jobQueue.jobs();
    }

    @Override
    public Collection<JobRun> getArchivedJobs() {
        return runMapArchive.values();
    }

    @Override
    public JobRun get(JobId jobId) {
        JobRun jobRun = activeRunMap.get(jobId); // Running job.
        if (jobRun == null) {
            jobRun = jobQueue.get(jobId); // Pending job.
        }
        if (jobRun == null) {
            jobRun = runMapArchive.get(jobId); // Completed job.
        }
        return jobRun;
    }

    @Override
    public List<Exception> getExceptionHistory(JobId jobId) {
        List<Exception> exceptions = runMapHistory.get(jobId);
        return exceptions == null ? runMapHistory.containsKey(jobId) ? Collections.emptyList() : null : exceptions;
    }

    @Override
    public int getJobQueueCapacity() {
        return ccs.getCCConfig().getJobQueueCapacity();
    }

    @Override
    public long getSuccessfulJobs() {
        return successfulJobs.get();
    }

    @Override
    public long getTotalFailedJobs() {
        return totalFailedJobs.get();
    }

    @Override
    public long getTotalCancelledJobs() {
        return totalCancelledJobs.get();
    }

    @Override
    public long getTotalRejectedJobs() {
        return totalRejectedJobs.get();
    }

    @Override
    public void setAdmissionListener(IJobAdmissionListener listener) {
        admissionListener = listener != null ? listener : IJobAdmissionListener.NO_OP;
    }

    private void pickJobsToRun() throws HyracksException {
        List<JobRun> selectedRuns = jobQueue.pull();
        for (JobRun run : selectedRuns) {
            executeJob(run);
        }
    }

    // Executes a job when the required capacity for the job is met.
    private void executeJob(JobRun run) throws HyracksException {
        run.setStartTime(System.currentTimeMillis());
        run.setStartTimeZoneId(ZoneId.systemDefault().getId());
        JobId jobId = run.getJobId();
        logJobCapacity(run, "running", Level.INFO);
        updateActiveJobCounts(run.getJobSpecification(), 1);
        activeRunMap.put(jobId, run);
        run.setStatus(JobStatus.RUNNING, null);
        notifyAdmissionEnded(run, IJobAdmissionListener.Result.ADMITTED);
        executeJobInternal(run);
    }

    // Queue a job when the required capacity for the job is not met.
    private void queueJob(JobRun jobRun) throws HyracksException {
        logJobCapacity(jobRun, "queueing", Level.INFO);
        jobRun.setStatus(JobStatus.PENDING, null);
        jobQueue.add(jobRun);
    }

    // a queued job leaves the queue exactly once, by one of pull() admitting it, pull() failing it, or cancel()
    // removing it, so each job is reported once without having to remember which have been
    private void notifyAdmissionEnded(JobRun run, IJobAdmissionListener.Result result) {
        try {
            admissionListener.admissionEnded(run.getJobSpecification(), System.nanoTime() - run.getCreateNanoTime(),
                    result);
        } catch (Exception e) {
            LOGGER.warn("Exception notifying end of admission ({}) of job {}", result, run.getJobId(), e);
        }
    }

    private void executeJobInternal(JobRun run) {
        try {
            run.getExecutor().startJob();
        } catch (Exception e) {
            LOGGER.log(Level.ERROR, "Aborting " + run.getJobId() + " due to failure during job start", e);
            final List<Exception> exceptions = Collections.singletonList(e);
            // fail the job then abort it
            run.setStatus(JobStatus.FAILURE, exceptions);
            // abort job will trigger JobCleanupWork
            run.getExecutor().abortJob(exceptions, NoOpCallback.INSTANCE);
        }
    }

    private ObjectNode createJobLogObject(final JobRun run) {
        ObjectMapper om = new ObjectMapper();
        ObjectNode jobLogObject = om.createObjectNode();
        ActivityClusterGraph acg = run.getActivityClusterGraph();
        jobLogObject.set("activity-cluster-graph", acg.toJSON());
        jobLogObject.set("job-run", run.toJSON());
        return jobLogObject;
    }

    private void checkJob(JobRun jobRun) throws HyracksException {
        if (jobRun == null) {
            throw HyracksException.create(ErrorCode.INVALID_INPUT_PARAMETER);
        }
    }

    private void releaseJobCapacity(JobRun jobRun) {
        final JobSpecification job = jobRun.getJobSpecification();
        jobCapacityController.release(job);
        logJobCapacity(jobRun, "released", Level.INFO);
    }

    private void logJobCapacity(JobRun jobRun, String jobStateDesc, Level lvl) {
        IClusterCapacity requiredResources = jobRun.getJobSpecification().getRequiredClusterCapacity();
        if (requiredResources == null) {
            return;
        }
        long requiredMemory = requiredResources.getAggregatedMemoryByteSize();
        int requiredCPUs = requiredResources.getAggregatedCores();
        if (requiredMemory == 0 && requiredCPUs == 0) {
            return;
        }
        IReadOnlyClusterCapacity clusterCapacity = jobCapacityController.getClusterCapacity();
        LOGGER.log(lvl,
                "{} {}, job memory={} & cpu={}, (new) cluster memory={}, cpu={}, queued={}, currently running={}, user queries={}, system queries={}, ddls={}, dmls={}, ingestions={}",
                jobStateDesc, jobRun.getJobId(), requiredMemory, requiredCPUs,
                clusterCapacity.getAggregatedMemoryByteSize(), clusterCapacity.getAggregatedCores(), jobQueue.size(),
                getRunningJobsCount(), queryJobs, sysQueryJobs, ddlJobs, dmlJobs, ingestionJobs);
    }

    private void handleException(HyracksException ex) {
        // matches() rather than a cast: a job creation listener can fail with an error code from another component
        if (ex.matchesAny(ErrorCode.JOB_QUEUE_FULL, ErrorCode.JOB_REQUIREMENTS_EXCEED_CAPACITY)) {
            incrementRejectedJobs();
        }
    }

    private void incrementSuccessfulJobs() {
        successfulJobs.incrementAndGet();
    }

    private void incrementFailedJobs() {
        totalFailedJobs.incrementAndGet();
    }

    private void incrementCancelledJobs() {
        totalCancelledJobs.incrementAndGet();
    }

    private void incrementRejectedJobs() {
        totalRejectedJobs.incrementAndGet();
    }
}
