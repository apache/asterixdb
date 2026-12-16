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
package org.apache.hyracks.api.job;

import java.util.List;

import org.apache.hyracks.api.exceptions.HyracksException;
import org.apache.hyracks.api.job.resource.IJobCapacityController;

/**
 * A listener for job related events.
 * <p>
 * Every notification is delivered on the cluster controller's work queue thread, the one thread that runs the
 * job manager. An implementation must not block, nor wait on anything that needs that thread: a synchronous call
 * through {@link org.apache.hyracks.api.client.IHyracksClientConnection}, or a lock that another thread holds across
 * such a call. The job manager otherwise stalls, or deadlocks.
 */
public interface IJobLifecycleListener {
    /**
     * Notify the listener that a job has been created
     *
     * @param jobId the job id
     * @param spec the job specification
     * @param status the status of the job; whether it will be executed or queued
     * @throws HyracksException HyracksException
     */
    void notifyJobCreation(JobId jobId, JobSpecification spec, IJobCapacityController.JobSubmissionStatus status)
            throws HyracksException;

    /**
     * Notify the listener that a job it was told of in {@link #notifyJobCreation} will not run after all, its
     * submission having failed. Neither {@link #notifyJobStart} nor {@link #notifyJobFinish} follows, and the
     * job id never reaches the client, so whatever the creation notification registered is released here or
     * not at all.
     *
     * @param jobId the job id
     * @param spec the job specification
     */
    default void notifyJobSubmissionFailed(JobId jobId, JobSpecification spec) {
    }

    /**
     * Notify the listener that the job has started on the cluster controller
     *
     * @param jobId the job id
     * @param spec the job specification
     *
     * @throws HyracksException HyracksException
     */
    void notifyJobStart(JobId jobId, JobSpecification spec) throws HyracksException;

    /**
     * Notify the listener that the job has been terminated, passing exceptions in case of failure
     *
     * @param jobId the job id
     * @param spec the job specification
     * @param jobStatus the job status
     * @param exceptions the job exceptions
     * @throws HyracksException HyracksException
     */
    void notifyJobFinish(JobId jobId, JobSpecification spec, JobStatus jobStatus, List<Exception> exceptions)
            throws HyracksException;
}
