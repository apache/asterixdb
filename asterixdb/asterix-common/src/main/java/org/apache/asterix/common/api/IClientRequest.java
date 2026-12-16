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
package org.apache.asterix.common.api;

import java.util.List;

import org.apache.asterix.common.dataflow.ICcApplicationContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.api.job.JobStatus;
import org.apache.hyracks.api.job.resource.IJobCapacityController;
import org.apache.hyracks.api.job.resource.IReadOnlyClusterCapacity;

import com.fasterxml.jackson.databind.node.ObjectNode;

public interface IClientRequest {

    enum State {

        RECEIVED("received"),
        RUNNING("running"),
        CANCELLED("cancelled"),
        COMPLETED("completed");

        private final String label;

        State(String label) {
            this.label = label;
        }

        public String getLabel() {
            return label;
        }
    }

    /**
     * A flag indicating if the request has been cancelled
     *
     * @return true if the request was cancelled, otherwise false
     */
    boolean isCancelled();

    /**
     * A system wide unique id representing this {@link IClientRequest}
     *
     * @return the system request id
     */
    String getId();

    /**
     * A user supplied id representing this {@link IClientRequest}
     *
     * @return the client supplied request id
     */
    String getClientContextId();

    /**
     * Mark the request as complete, non-cancellable anymore
     */
    void complete();

    /**
     * Mark the request as cancellable
     */
    void markCancellable();

    /**
     * Mark the request as not cancellable if it has not been cancelled yet.
     *
     * @return true if the request was marked as not cancellable. Otherwise, false without changing anything.
     */
    boolean markUncancellable();

    /**
     * @return true if the request can be cancelled. Otherwise false.
     */
    boolean isCancellable();

    /**
     * Cancel a request
     *
     * @param appCtx
     * @throws HyracksDataException
     */
    boolean cancel(ICcApplicationContext appCtx) throws HyracksDataException;

    /**
     * Called when the request is archived.
     * The request is archived when it is completed or cancelled and removed from the list of running requests.
     */
    void archived();

    /**
     * @return A json string representation of this request
     */
    String toJson();

    /**
     * @return A json node representation of this request
     */
    ObjectNode asJson();

    /**
     * @return A redacted json node representation of this request
     */
    ObjectNode asRedactedJson();

    /**
     * Called when the job is created.
     * Delivered on the job manager's thread: see {@link org.apache.hyracks.api.job.IJobLifecycleListener}.
     *
     * @param jobId the job id
     * @param requiredClusterCapacity the required resources by the job
     * @param status the status of the job; whether it will be executed or queued
     */
    void jobCreated(JobId jobId, IReadOnlyClusterCapacity requiredClusterCapacity,
            IJobCapacityController.JobSubmissionStatus status);

    /**
     * Called when the job starts running.
     * Delivered on the job manager's thread: see {@link org.apache.hyracks.api.job.IJobLifecycleListener}.
     *
     * @param jobId the job id
     */
    void jobStarted(JobId jobId);

    /**
     * Called when the job finishes.
     * Delivered on the job manager's thread: see {@link org.apache.hyracks.api.job.IJobLifecycleListener}.
     *
     * @param jobId the job id
     * @param jobStatus the final job status
     * @param exceptions exceptions encountered if any
     */
    void jobFinished(JobId jobId, JobStatus jobStatus, List<Exception> exceptions);

    /**
     * Called when a handle to the given job's results was returned to the client, i.e. they must be
     * kept until fetched or expired.
     *
     * @param jobId the job id
     */
    void markResultPending(JobId jobId);

    /**
     * Called when the given job's results were swept, i.e. they can no longer be fetched.
     *
     * @param jobId the job id
     */
    void resultSwept(JobId jobId);

    /** @return true if the client may still fetch the results of any job of this request */
    boolean hasPendingResults();

}
