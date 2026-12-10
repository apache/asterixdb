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
package org.apache.asterix.app.result;

import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.apache.asterix.common.dataflow.ICcApplicationContext;
import org.apache.asterix.translator.ClientRequest;
import org.apache.asterix.translator.ResultMetadata;
import org.apache.hyracks.api.exceptions.Warning;
import org.apache.hyracks.api.job.HyracksJobProperty;
import org.apache.hyracks.api.job.JobFlag;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.api.job.JobKind;
import org.apache.hyracks.api.result.IJobResultCallback;
import org.apache.hyracks.api.result.ResultJobRecord;
import org.apache.hyracks.api.result.ResultSetMetaData;
import org.apache.hyracks.control.cc.ClusterControllerService;
import org.apache.hyracks.control.cc.job.IJobManager;
import org.apache.hyracks.control.cc.job.JobRun;
import org.apache.hyracks.control.common.job.profiling.om.JobProfile;
import org.apache.hyracks.control.common.job.profiling.om.JobletProfile;
import org.apache.hyracks.control.common.job.profiling.om.TaskProfile;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class JobResultCallback implements IJobResultCallback {

    private static final Logger LOGGER = LogManager.getLogger();
    private final ICcApplicationContext appCtx;

    public JobResultCallback(ICcApplicationContext appCtx) {
        this.appCtx = appCtx;
    }

    @Override
    public void completed(JobId jobId, ResultJobRecord resultJobRecord) {
        try {
            updateResultMetadata(jobId, resultJobRecord);
        } catch (Exception e) {
            LOGGER.error("failed to update result metadata for {}", jobId, e);
        }
    }

    @Override
    public void notifyResultSweep(JobId jobId, ResultJobRecord resultJobRecord) {
        String requestId = resultJobRecord.getRequestId();
        if (requestId != null) {
            appCtx.getRequestTracker().notifyResultSweep(jobId, requestId);
        }
    }

    private void updateResultMetadata(JobId jobId, ResultJobRecord resultJobRecord) {
        final ResultSetMetaData resultSetMetaData = resultJobRecord.getResultSetMetaData();
        if (resultSetMetaData == null) {
            keepStatsOnRequest(jobId, resultJobRecord.getRequestId());
            return;
        }
        final ResultMetadata metadata = (ResultMetadata) resultSetMetaData.getMetadata();
        metadata.setJobDuration(resultJobRecord.getJobDuration());
        metadata.setResultCount(resultJobRecord.getResultCount());
        metadata.setResultSetOrdered(resultJobRecord.isResultSetOrdered());
        aggregateJobStats(jobId, metadata, true);
    }

    // a job without a result set has no result metadata to carry its statistics, and its run cannot be read
    // back later since only the last few are retained; the request that ran it keeps them instead, without
    // the profile, which such a statement does not report
    private void keepStatsOnRequest(JobId jobId, String requestId) {
        if (requestId == null || !isDml(jobId)) {
            return;
        }
        if (appCtx.getRequestTracker().get(requestId) instanceof ClientRequest request) {
            ResultMetadata stats = new ResultMetadata(null);
            aggregateJobStats(jobId, stats, false);
            request.setJobStats(jobId, stats);
        }
    }

    // only the statement that runs a DML job reads the statistics back; nothing would take another job's
    private boolean isDml(JobId jobId) {
        IJobManager jobManager =
                ((ClusterControllerService) appCtx.getServiceContext().getControllerService()).getJobManager();
        JobRun run = jobManager.get(jobId);
        return run != null && run.getJobSpecification().getProperty(HyracksJobProperty.JOB_KIND) == JobKind.DML;
    }

    private void aggregateJobStats(JobId jobId, ResultMetadata metadata, boolean withProfile) {
        long processedObjects = 0;
        long mutationCount = 0;
        long aggregateTotalWarningsCount = 0;
        long pagesRead = 0;
        long nonPagedReads = 0;
        long cloudReadRequestsCount = 0;
        long cloudPagesRead = 0;
        long cloudPagesPersisted = 0;
        long spillBytesWritten = 0;
        long spillBytesRead = 0;
        Set<Warning> AggregateWarnings = new HashSet<>();
        IJobManager jobManager =
                ((ClusterControllerService) appCtx.getServiceContext().getControllerService()).getJobManager();
        final JobRun run = jobManager.get(jobId);
        if (run != null) {
            final JobProfile jobProfile = run.getJobProfile();
            final Collection<JobletProfile> jobletProfiles = jobProfile.getJobletProfiles().values();
            final long maxWarnings = run.getJobSpecification().getMaxWarnings();
            for (JobletProfile jp : jobletProfiles) {
                final Collection<TaskProfile> jobletTasksProfile = jp.getTaskProfiles().values();
                for (TaskProfile tp : jobletTasksProfile) {
                    processedObjects += tp.getStatsCollector().getAggregatedStats().getInputTupleCounter().get();
                    mutationCount += tp.getStatsCollector().getAggregatedStats().getModifiedTupleCounter().get();
                    pagesRead += tp.getStatsCollector().getAggregatedStats().getPageReadCounter().get();
                    nonPagedReads += tp.getStatsCollector().getAggregatedStats().coldReadCounter().get();
                    cloudReadRequestsCount +=
                            tp.getStatsCollector().getAggregatedStats().cloudReadRequestCounter().get();
                    cloudPagesRead += tp.getStatsCollector().getAggregatedStats().cloudReadPageCounter().get();
                    cloudPagesPersisted += tp.getStatsCollector().getAggregatedStats().cloudPersistPageCounter().get();
                    spillBytesWritten += tp.getStatsCollector().getAggregatedStats().getBytesWritten().get();
                    spillBytesRead += tp.getStatsCollector().getAggregatedStats().getBytesRead().get();
                    aggregateTotalWarningsCount += tp.getTotalWarningsCount();
                    Set<Warning> taskWarnings = tp.getWarnings();
                    if (AggregateWarnings.size() < maxWarnings && !taskWarnings.isEmpty()) {
                        Iterator<Warning> taskWarningsIt = taskWarnings.iterator();
                        while (AggregateWarnings.size() < maxWarnings && taskWarningsIt.hasNext()) {
                            AggregateWarnings.add(taskWarningsIt.next());
                        }
                    }
                }
            }
            metadata.setEndTimeMillis(System.currentTimeMillis());
            metadata.setQueueWaitTimeNanos(TimeUnit.MILLISECONDS.toNanos(run.getQueueWaitTime()));
        }
        metadata.setProcessedObjects(processedObjects);
        metadata.setMutationCount(mutationCount);
        metadata.setBufferCacheHitRatio(pagesRead > 0 ? (pagesRead - nonPagedReads) / (double) pagesRead : Double.NaN);
        metadata.setBufferCachePageReadCount(pagesRead);
        metadata.setCloudReadRequestsCount(cloudReadRequestsCount);
        metadata.setCloudPagesReadCount(cloudPagesRead);
        metadata.setCloudPagesPersistedCount(cloudPagesPersisted);
        metadata.setSpill(spillBytesWritten, spillBytesRead);
        metadata.setWarnings(AggregateWarnings);
        metadata.setTotalWarningsCount(aggregateTotalWarningsCount);
        if (withProfile && run != null && run.getFlags() != null && run.getFlags().contains(JobFlag.PROFILE_RUNTIME)) {
            metadata.setJobProfile(run.getJobProfile().toJSON());
        } else {
            metadata.setJobProfile(null);
        }
    }
}
